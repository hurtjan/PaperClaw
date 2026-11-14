"""Source import: extraction, normalization, the converter thread."""
from __future__ import annotations

from datetime import timedelta
from importlib.metadata import version
from pathlib import Path
import html
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any


from .artifacts import sha256
from .config import env_value
from . import ingest_store
from .patch import (
    addressed_view,
)
from .synthetic import (
    SYNTHETIC_ROOT_MARKER,
    load_synthetic_root_marker,
    synthetic_inbox_violation,
)
from .task_rules import (
    ValidationError,
)
from .service_common import (
    ExtractedPdf,
    _CONVERTER_RETRY_LIMIT,
    _IMPORT_CLAIM_TIMEOUT_SECONDS,
    _IMPORT_SUFFIXES,
    _LATEX_SUFFIXES,
    _LOG,
    _PDF_CONVERT_SCRIPT,
    _PDF_PAGES_TIMEOUT,
    _PDF_PAGE_COUNT_SNIPPET,
    _read_stable,
    _require_fixture,
    _utcnow,
)


class ImportMixin:
    """IngestService part for turning inbox files into revisions: queue, extraction, normalization."""

    @staticmethod
    def _normalize(raw: str, *, unescape_entities: bool = False) -> str:
        """Return the clean text workers see; callers keep ``raw.txt`` untouched.

        Docling (PDF) export escapes markup, so ``&amp;`` arrives literally and
        ``unescape_entities`` decodes it (well-formed ``&name;`` and ``&#...;``
        only). Other sources keep entity text as written. Non-breaking spaces
        (U+00A0, U+202F, U+2007) become plain spaces for every source, because
        models cannot type them.
        """
        # addressed_view numbers lines by "\n" alone, so a line break decoded
        # from an entity (e.g. "&#10;") must become a space, not a new line.
        line_breaks = "\n\r\x0b\x0c\x1c\x1d\x1e\x85  "

        def decode(match: re.Match[str]) -> str:
            return "".join(
                " " if character in line_breaks else character
                for character in html.unescape(match.group(0))
            )

        normalized = raw
        if unescape_entities:
            normalized = re.sub(
                r"&(?:#[xX][0-9A-Fa-f]+|#[0-9]+|[A-Za-z][A-Za-z0-9]*);",
                decode,
                normalized,
            )
        normalized = normalized.translate({0xA0: " ", 0x202F: " ", 0x2007: " "})
        normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
        normalized = "\n".join(line.rstrip() for line in normalized.split("\n"))
        return normalized.rstrip("\n") + "\n"

    def _extract_pdf(self, content: bytes) -> ExtractedPdf:
        """Convert in a child process under a hard timeout (see pdfconvert.py).

        A PDF that hangs or crashes docling costs only its own child: on timeout
        the child's process group is killed and the import row fails with the reason.
        """
        workdir = Path(tempfile.mkdtemp(prefix="paperclaw-pdf-"))
        try:
            source = workdir / "source.pdf"
            source.write_bytes(content)
            pages = self._pdf_page_count(source, workdir)
            limit = self._pdf_time_limit(pages)
            self._run_pdf_convert(workdir, source, limit, pages)
            try:
                payload = json.loads((workdir / "result.json").read_text(encoding="utf-8"))
                text = str(payload["text"])
                page_count = int(payload["page_count"])
                status = str(payload["status"])
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise ValidationError("PDF conversion produced no result") from exc
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
        if status != "SUCCESS":
            raise ValidationError(f"PDF conversion incomplete (status {status})")
        if not text.strip():
            raise ValidationError("PDF has no extractable text; OCR is deferred")
        return ExtractedPdf(
            text=text,
            page_count=page_count,
            extractor="Docling",
            extractor_version=version("docling"),
        )

    def _pdf_page_count(self, source: Path, workdir: Path) -> int | None:
        """Page count from a short child; None on any failure, timeout or garbage."""
        override = env_value("PAPERCLAW_PDF_PAGES_CMD")
        command = (
            shlex.split(override)
            if override
            else [sys.executable, "-I", "-c", _PDF_PAGE_COUNT_SNIPPET]
        )
        out = workdir / "pages.txt"
        try:
            code, _ = self._run_pdf_child(
                [*command, str(source), str(out)], "pages", workdir, _PDF_PAGES_TIMEOUT
            )
        except OSError:
            return None
        if code != 0:  # None means the child timed out and was killed
            return None
        try:
            pages = int(out.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None
        return pages if pages >= 1 else None

    def _pdf_time_limit(self, pages: int | None) -> float:
        """min(MAX, BASE + PER_PAGE * pages); BASE * 5 when the page count is unknown."""
        base = self.settings.pdf_timeout_base
        if pages is None:
            estimate = base * 5
        else:
            estimate = base + self.settings.pdf_timeout_per_page * pages
        return min(self.settings.pdf_timeout_max, estimate)

    def _run_pdf_convert(
        self, workdir: Path, source: Path, limit: float, pages: int | None
    ) -> None:
        """Run the converter child; on success it has written workdir/result.json.

        PAPERCLAW_PDF_CONVERT_CMD (test hook) replaces the child command.
        """
        override = env_value("PAPERCLAW_PDF_CONVERT_CMD")
        command = (
            shlex.split(override)
            if override
            else [sys.executable, "-I", str(_PDF_CONVERT_SCRIPT)]
        )
        code, tail = self._run_pdf_child(
            [*command, str(source), str(workdir / "result.json")],
            "convert",
            workdir,
            limit,
        )
        if code is None:
            known = "page count unknown" if pages is None else f"{pages} pages"
            raise ValidationError(
                f"PDF conversion timed out after {limit:.0f} s ({known})"
            )
        if code != 0:
            raise ValidationError(
                "source is not a readable PDF" + (f": {tail}" if tail else "")
            )

    def _run_pdf_child(
        self, command: list[str], label: str, workdir: Path, limit: float
    ) -> tuple[int | None, str]:
        """Run one child in its own session under a hard limit.

        Returns (exit code, stderr tail); the code is None on timeout, after the
        whole process group was killed. stdout and stderr go to files: the MCP
        server talks over stdio, so a child must never inherit it.
        """
        stderr_path = workdir / f"{label}.stderr"
        with (workdir / f"{label}.stdout").open("wb") as out, stderr_path.open("wb") as err:
            proc = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                start_new_session=True,
            )
        try:
            code = proc.wait(timeout=limit)
        except subprocess.TimeoutExpired:
            self._kill_pdf_child(proc)
            return None, ""
        except BaseException:
            self._kill_pdf_child(proc)
            raise
        # Best effort: grandchildren that outlived a normal exit are still in the group.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        tail = stderr_path.read_bytes().decode("utf-8", errors="replace")[-300:].strip()
        return code, tail

    @staticmethod
    def _kill_pdf_child(proc: subprocess.Popen) -> None:
        # Same pattern as dispatch.py: SIGKILL the whole session, then reap.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            proc.kill()
        proc.wait()

    @staticmethod
    def _extract_latex(content: bytes) -> ExtractedPdf:
        """LaTeX source (``.tex``, gzip, arXiv tarball) through pylatexenc; offline."""
        from .latex import LatexError, extract_latex

        try:
            converted = extract_latex(content)
        except LatexError as exc:
            raise ValidationError(str(exc)) from exc
        return ExtractedPdf(
            text=converted.text,
            page_count=0,
            extractor="pylatexenc LaTeX",
            extractor_version=converted.converter,
        )

    @staticmethod
    def _read_sidecar(path: Path, digest: str) -> str | None:
        """The ``arxiv_fetch`` sidecar (``<file>.meta.json``) when it describes exactly these bytes."""
        sidecar = path.with_name(path.name + ".meta.json")
        try:
            if sidecar.is_symlink() or not sidecar.is_file() or sidecar.stat().st_size > 65536:
                return None
            text = sidecar.read_text(encoding="utf-8")
            meta = json.loads(text)
        except (OSError, ValueError):
            return None
        if not isinstance(meta, dict) or meta.get("sha256") != digest:
            return None
        return text

    @staticmethod
    def _extract_text(content: bytes) -> ExtractedPdf:
        try:
            # "utf-8-sig" is strict UTF-8 that also drops one leading byte-order
            # mark. Editors such as Windows Notepad prepend a BOM; leaving it in
            # would put U+FEFF at the start of line 1 in raw.txt and every
            # downstream addressed view (and a BOM-only file would not look empty).
            text = content.decode("utf-8-sig", errors="strict")
        except UnicodeDecodeError as exc:
            raise ValidationError("source text is not valid UTF-8") from exc
        # Text files commonly use CRLF or legacy CR line endings. Keep the
        # original bytes as the source artifact, while giving downstream stages
        # one predictable newline convention.
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        if not text.strip():
            raise ValidationError("text source is empty")
        return ExtractedPdf(
            text=text,
            page_count=0,
            extractor="UTF-8 text",
            extractor_version="1",
        )

    def _waiver_rejection(self) -> str | None:
        """Why an isolation waiver is not allowed for this root, or None if it is."""
        if load_synthetic_root_marker(self.settings.root) is None:
            return (
                "isolation_waiver is only allowed for a prepared synthetic "
                f"live-ingestion root; {SYNTHETIC_ROOT_MARKER} not found or invalid"
            )
        violation = synthetic_inbox_violation(self.settings.root)
        if violation is not None:
            return (
                "isolation_waiver is only allowed while the inbox holds only the "
                f"synthetic fixture: {violation}"
            )
        return None

    def _enqueue_imports(self, run_id: str) -> None:
        """Hash the inbox and queue every unknown file for conversion."""
        with self._database() as database:
            waiver = bool(self._require_run(database, run_id)[6])
        if waiver:
            # Every import path (start and resume) passes here; a waived run may
            # never import anything but the synthetic fixture.
            violation = synthetic_inbox_violation(self.settings.root)
            if violation is not None:
                raise ValidationError(
                    "isolation_waiver run refuses to import: the inbox no longer "
                    f"holds only the synthetic fixture: {violation}"
                )
        entries: list[tuple[str, str, int, int]] = []
        seen: set[str] = set()
        for source in sorted(self.settings.inbox.iterdir()):
            if (
                source.suffix.lower() not in _IMPORT_SUFFIXES
                or source.is_symlink()
                or not source.is_file()
            ):
                continue
            content, mtime_ns = _read_stable(source)
            digest = sha256(content)
            _require_fixture(waiver, digest, source.name)
            if digest in seen:
                continue
            seen.add(digest)
            entries.append((source.name, digest, len(content), mtime_ns))
        published = self._published_hashes() if entries else set()
        with self._database() as database:
            # A resume retries earlier failures by re-reading the inbox.
            ingest_store.delete_failed_imports(database, run_id)
            active = ingest_store.active_import_hashes(database, run_id)
            for name, digest, size, mtime in entries:
                if (
                    digest in active
                    or digest in published
                    or ingest_store.source_hash_known(database, digest)
                ):
                    continue
                ingest_store.insert_import(
                    database, self._identifier("imp"), run_id, name, digest, size, mtime
                )
            self._finish_scan(database, run_id)

    def _published_hashes(self) -> set[str]:
        """Source hashes already in the corpus. A corpus that cannot be read right now (a writer has
        it) gives an empty set: the ingestion database still catches most repeats, and a paper
        imported twice is caught as a self match before finalize."""
        try:
            return self._corpus().source_hashes()
        except Exception as exc:  # duckdb lock/connection errors
            _LOG.warning("corpus not readable for the import check: %s", exc)
            return set()

    @staticmethod
    def _finish_scan(database: Any, run_id: str) -> None:
        """Mark the scan complete once no file is queued or converting."""
        pending, failed = ingest_store.import_counts(database, run_id)
        if pending:
            return
        if failed:
            error = ingest_store.first_failed_import_error(database, run_id)
            ingest_store.mark_scan_incomplete(database, run_id, error.split(":", 1)[0])
        else:
            ingest_store.mark_scan_complete(database, run_id)

    def _claim_import(self, run_id: str | None) -> tuple[Any, ...] | None:
        with self._database() as database:
            row = ingest_store.next_queued_import(database, run_id)
            if row is not None:
                ingest_store.mark_import_converting(
                    database, self._owner, _utcnow(), row[0]
                )
            return row

    def _process_import(self, row: tuple[Any, ...]) -> Exception | None:
        """Convert one claimed file; the database lock is held only for writes."""
        import_id, run_id, name, digest, waiver = row
        try:
            path = self.settings.inbox / name
            if path.is_symlink() or not path.is_file():
                raise ValidationError(f"source disappeared while importing: {name}")
            content, _ = _read_stable(path)
            if sha256(content) != digest:
                raise ValidationError(f"source changed while importing: {name}")
            _require_fixture(waiver, digest, name)
            suffix = path.suffix.lower()
            if suffix == ".pdf":
                extracted = self._extract_pdf(content)
            elif suffix in _LATEX_SUFFIXES:
                extracted = self._extract_latex(content)
            else:
                extracted = self._extract_text(content)
            sidecar = self._read_sidecar(path, digest)
            normalized = addressed_view(
                self._normalize(
                    extracted.text, unescape_entities=extracted.extractor == "Docling"
                )
            )
            published = digest in self._published_hashes()
            with self._database() as database:
                if published or ingest_store.source_id_by_hash(database, digest) is not None:
                    ingest_store.mark_import_skipped(database, import_id)
                    self._finish_scan(database, run_id)
                    return None
                self._write_import(
                    database, import_id, run_id, name, suffix, digest, content, extracted, normalized, sidecar
                )
                self._finish_scan(database, run_id)
            return None
        except Exception as exc:
            try:
                with self._database() as database:
                    ingest_store.mark_import_failed(
                        database, f"{type(exc).__name__}: {exc}", import_id
                    )
                    self._finish_scan(database, run_id)
            except Exception:
                _LOG.exception("could not record import failure")
            return exc
        finally:
            self._import_changed.set()

    def _write_import(
        self,
        database: Any,
        import_id: str,
        run_id: str,
        name: str,
        suffix: str,
        digest: str,
        content: bytes,
        extracted: ExtractedPdf,
        normalized: str,
        sidecar: str | None = None,
    ) -> None:
        """Store the source, raw and normalized text (write-once artifacts), create the source and
        revision rows and the first (structure) task, and mark the import imported."""
        source_id, ingest_id, revision_id = (
            self._identifier("src"),
            self._identifier("ing"),
            self._identifier("rev"),
        )
        self.store.write_once_bytes(revision_id, f"source{suffix}", content)
        self.store.write_once_text(revision_id, "raw.txt", extracted.text)
        if sidecar is not None:
            self.store.write_once_text(revision_id, "source.meta.json", sidecar)
        self.store.write_once_text(revision_id, "normalized.txt", normalized)
        ingest_store.insert_source(database, source_id, digest, name, len(content))
        ingest_store.insert_revision(
            database,
            revision_id,
            source_id,
            ingest_id,
            extracted.extractor,
            extracted.extractor_version,
            extracted.page_count,
        )
        self._insert_task(
            database,
            run_id,
            revision_id,
            "structure",
            input_sha256=sha256(normalized.encode()),
        )
        ingest_store.mark_import_imported(database, revision_id, import_id)

    def _drain_imports(self, run_id: str) -> None:
        """Synchronous mode: convert this run's queue; the first failure raises."""
        while (row := self._claim_import(run_id)) is not None:
            error = self._process_import(row)
            if error is not None:
                with self._database() as database:
                    ingest_store.delete_queued_imports(database, run_id)
                raise error

    def _ensure_converter(self) -> None:
        with self._thread_lock:
            if self._converter_thread is None or not self._converter_thread.is_alive():
                self._converter_thread = threading.Thread(
                    target=self._converter_loop,
                    name="paperclaw-import-converter",
                    daemon=True,
                )
                self._converter_thread.start()

    def _converter_loop(self) -> None:
        failures = 0
        delay = self._converter_backoff
        while True:
            with self._thread_lock:
                try:
                    row = self._claim_import(None)
                    failed = False
                except Exception:
                    _LOG.exception("import claim failed")
                    row, failed = None, True
                if row is None and (not failed or failures >= _CONVERTER_RETRY_LIMIT):
                    self._converter_thread = None
                    return
            if failed:
                # Rows may still be queued: back off and retry instead of
                # leaving them with no converter.
                failures += 1
                time.sleep(delay)
                delay = min(delay * 2, 5.0)
                continue
            failures, delay = 0, self._converter_backoff
            self._process_import(row)

    def _start_imports(self, run_id: str) -> None:
        if self._background_imports:
            self._ensure_converter()
        else:
            self._drain_imports(run_id)

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _reset_stale_imports(self, database: Any, run_id: str | None) -> int:
        """Requeue converting rows whose owner is gone; never touch a live claim.

        A row is stale when this instance owns it but its converter thread is
        not running, when its owner process is dead, when it has no recorded
        owner (legacy), or when the claim is older than the claim timeout.
        """
        thread = self._converter_thread
        local_alive = (
            self._background_imports and thread is not None and thread.is_alive()
        )
        cutoff = _utcnow() - timedelta(seconds=_IMPORT_CLAIM_TIMEOUT_SECONDS)
        stale: list[str] = []
        for import_id, owner, claimed_at in ingest_store.converting_imports(database, run_id):
            if owner is None or claimed_at is None or claimed_at < cutoff:
                stale.append(import_id)
            elif owner == self._owner:
                if not local_alive:
                    stale.append(import_id)
            else:
                try:
                    pid = int(owner.split(":", 1)[0])
                except ValueError:
                    stale.append(import_id)
                    continue
                if not self._pid_alive(pid):
                    stale.append(import_id)
        for import_id in stale:
            ingest_store.requeue_import(database, import_id)
        return len(stale)

    def _recover_imports(self, run_id: str) -> None:
        """Rows left converting by a dead owner go back to the queue."""
        with self._database() as database:
            self._reset_stale_imports(database, run_id)

    def _revive_converter(self, run_id: str) -> None:
        """Background mode: restart a dead converter while this run has queued files."""
        if not self._background_imports:
            return
        thread = self._converter_thread
        if thread is not None and thread.is_alive():
            return
        with self._database() as database:
            self._reset_stale_imports(database, run_id)
            queued = ingest_store.count_queued_imports_of_run(database, run_id)
        if queued:
            self._ensure_converter()
