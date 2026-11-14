"""Explicit arXiv fetch: LaTeX source (or PDF) into ``inbox/`` with a metadata sidecar.

The only module besides ``s2.py`` that talks to the network, and only when the user
runs ``arxiv_fetch`` (coordinator tool) or ``scripts/arxiv_fetch.py``. Ingest, matching
and queries never import it. Pacing is at least ``MIN_INTERVAL`` seconds between
requests and every request carries a descriptive User-Agent (no email).

Files: ``inbox/arxiv_<id>v<n>.tar.gz`` (or ``.pdf`` / ``.tex``) plus
``<file>.meta.json`` = {arxiv_id, version, title, kind, s2_id, publication_id,
fetched_at, sha256}. The importer reads the sidecar and, at finalize, stores the arXiv
and S2 ids as the new publication's identifiers.
"""

from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from hashlib import sha256
from typing import Any, Callable

from .config import Settings
from .corpus import CorpusStore
from .identifiers import normalize_arxiv

USER_AGENT = "paperclaw-arxiv/1 (research corpus tool; polite, rate-limited)"
MIN_INTERVAL = 3.0
MAX_BYTES = 100 * 1024 * 1024
API = "http://export.arxiv.org/api/query?id_list="
EPRINT = "https://arxiv.org/e-print/"
PDF = "https://arxiv.org/pdf/"


class ArxivError(RuntimeError):
    """An arXiv lookup or download failed (HTTP, network, size limit, or nothing to download)."""


def file_stem(arxiv_id: str, version: int) -> str:
    return f"arxiv_{arxiv_id.replace('/', '_')}v{version}"


class ArxivClient:
    """Minimal arXiv HTTP client: one paced, retrying, size-capped GET (opener and clock are injectable)."""

    def __init__(
        self,
        *,
        opener: Callable[..., Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        min_interval: float = MIN_INTERVAL,
        retries: int = 3,
    ) -> None:
        self._opener = opener or urllib.request.urlopen
        self._sleep, self._clock = sleep, clock
        self.min_interval = max(min_interval, 0.0)
        self.retries = retries
        self._last: float | None = None

    def get(self, url: str, timeout: float = 90) -> tuple[bytes, str]:
        """``(body, content_type)``; paced, retried on 429/5xx/network errors, size-capped."""
        delay = 5.0
        for attempt in range(self.retries + 1):
            if self._last is not None:
                wait = self.min_interval - (self._clock() - self._last)
                if wait > 0:
                    self._sleep(wait)
            self._last = self._clock()
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            try:
                with self._opener(request, timeout=timeout) as response:
                    body = response.read(MAX_BYTES + 1)
                    kind = response.headers.get("Content-Type", "") if response.headers else ""
                if len(body) > MAX_BYTES:
                    raise ArxivError("download larger than the size limit")
                return body, kind
            except urllib.error.HTTPError as error:
                if error.code in {429, 500, 502, 503, 504} and attempt < self.retries:
                    self._sleep(delay)
                    delay *= 2
                    continue
                raise ArxivError(f"HTTP {error.code} for {url}") from error
            except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                if attempt < self.retries:
                    self._sleep(delay)
                    delay *= 2
                    continue
                raise ArxivError(f"network error for {url}: {error}") from error
        raise ArxivError(f"could not fetch {url}")


def _latest(client: ArxivClient, arxiv_id: str) -> tuple[int, str | None]:
    body, _ = client.get(API + arxiv_id)
    text = body.decode("utf-8", errors="replace")
    entry = re.search(r"<entry>(.*?)</entry>", text, re.DOTALL)
    if entry is None:
        raise ArxivError("arXiv has no such paper")
    version = re.search(r"<id>[^<]*/abs/[^<]*?v(\d+)</id>", entry.group(1))
    title = re.search(r"<title>(.*?)</title>", entry.group(1), re.DOTALL)
    return (int(version.group(1)) if version else 1,
            re.sub(r"\s+", " ", title.group(1)).strip() if title else None)


class ArxivService:
    """Downloads arXiv papers (LaTeX source or PDF) into the inbox on explicit request, with a sidecar
    `.meta.json`; reads the corpus only to resolve ids and skip papers already present."""

    def __init__(self, settings: Settings, client: ArxivClient | None = None, store: CorpusStore | None = None) -> None:
        self.settings = settings
        self.client = client or ArxivClient()
        self.store = store or CorpusStore(settings.corpus_database)

    # -- id resolution (read-only corpus) -----------------------------------

    def _resolve(self, wanted: str) -> tuple[str | None, str | None, str | None]:
        """``(arxiv_id, publication_id hint, s2_id)`` for an arXiv id or a publication id."""
        arxiv = normalize_arxiv(wanted)
        publication_id = None if arxiv else wanted
        s2_id = None
        if not self.store.path.is_file():
            return arxiv, publication_id, None
        with self.store._read_connection() as con:
            if arxiv is None:
                row = con.execute(
                    "SELECT json_extract_string(external_ids, '$.ArXiv'), s2_id FROM s2_records "
                    "WHERE subject_kind = 'publication' AND subject_id = ?", [wanted]).fetchone()
                if row and row[0]:
                    arxiv, s2_id = normalize_arxiv(row[0]), row[1]
                if arxiv is None:
                    row = con.execute(
                        "SELECT value FROM publication_identifiers WHERE publication_id = ? AND scheme = 'arxiv'",
                        [wanted]).fetchone()
                    arxiv = row[0] if row else None
            else:
                row = con.execute(
                    "SELECT subject_id, s2_id FROM s2_records WHERE subject_kind = 'publication' "
                    "AND lower(json_extract_string(external_ids, '$.ArXiv')) = ? LIMIT 1", [arxiv]).fetchone()
                if row:
                    publication_id, s2_id = row
        return arxiv, publication_id, s2_id

    def _in_corpus(self, arxiv: str) -> bool:
        if not self.store.path.is_file():
            return False
        with self.store._read_connection() as con:
            return con.execute(
                "SELECT 1 FROM publication_identifiers i JOIN publications p USING(publication_id) "
                "WHERE i.scheme = 'arxiv' AND i.value = ? AND p.state <> 's2_stub' LIMIT 1", [arxiv]).fetchone() is not None

    def _already_fetched(self, arxiv: str) -> bool:
        prefix = f"arxiv_{arxiv.replace('/', '_')}v"
        for folder in (self.settings.inbox, self.settings.processed):
            if folder.is_dir() and any(
                p.name.startswith(prefix) and not p.name.endswith(".meta.json") for p in folder.rglob("arxiv_*")
            ):
                return True
        return False

    # -- fetch -----------------------------------------------------------------

    def fetch(self, ids: list[str], prefer: str = "source", force: bool = False) -> dict[str, Any]:
        """Fetch each arXiv id or publication id into the inbox; `prefer` is "source" or "pdf".
        Returns `{"results": {id: outcome text}, "counts": {first word of outcome: n}}`; failures are
        reported per id, not raised."""
        if prefer not in {"source", "pdf"}:
            raise ValueError("prefer must be 'source' or 'pdf'")
        report: dict[str, str] = {}
        for wanted in ids:
            try:
                report[wanted] = self._fetch_one(wanted, prefer, force)
            except ArxivError as error:
                report[wanted] = f"error: {error}"[:200]
            except OSError as error:
                report[wanted] = f"error: {error}"[:200]
        counts: dict[str, int] = {}
        for value in report.values():
            key = value.split(":")[0].split(" ")[0]
            counts[key] = counts.get(key, 0) + 1
        return {"results": report, "counts": counts}

    def _fetch_one(self, wanted: str, prefer: str, force: bool) -> str:
        """Download one paper (source first when preferred, PDF as fallback) and write file plus sidecar
        to the inbox. Returns "fetched <name>", "no_arxiv_id", "already_in_corpus" or "already_fetched"."""
        arxiv, publication_id, s2_id = self._resolve(wanted)
        if arxiv is None:
            return "no_arxiv_id"
        if self._in_corpus(arxiv) and not force:
            return "already_in_corpus"
        if self._already_fetched(arxiv) and not force:
            return "already_fetched"
        requested = re.search(r"v(\d+)$", wanted.strip())
        latest, title = _latest(self.client, arxiv)
        version = int(requested.group(1)) if requested else latest
        data, kind = (b"", "")
        if prefer == "source":
            try:
                data, kind = self.client.get(f"{EPRINT}{arxiv}v{version}")
            except ArxivError:
                data = b""
        if data[:5] == b"<!DOC" or data[:5].lower() == b"<html":
            data = b""
        if not data:
            data, kind = self.client.get(f"{PDF}{arxiv}v{version}")
            if not data.startswith(b"%PDF"):
                raise ArxivError("neither source nor PDF available")
        if data.startswith(b"%PDF"):
            suffix, form = ".pdf", "pdf"
        elif data[:2] == b"\x1f\x8b":
            suffix, form = ".tar.gz", "source"
        else:
            suffix, form = ".tex", "source"
        name = file_stem(arxiv, version) + suffix
        inbox = self.settings.inbox
        inbox.mkdir(parents=True, exist_ok=True)
        meta = {
            "arxiv_id": arxiv, "version": version, "title": title, "kind": form,
            "s2_id": s2_id, "publication_id": publication_id,
            "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "sha256": sha256(data).hexdigest(),
        }
        meta = {k: v for k, v in meta.items() if v is not None}
        sidecar = inbox / (name + ".meta.json")
        part = inbox / (name + ".part")
        sidecar.write_text(json.dumps(meta, indent=1, sort_keys=True), encoding="utf-8")
        part.write_bytes(data)
        part.replace(inbox / name)
        return f"fetched {name}"
