"""Semantic Scholar (S2) pulling, run only on explicit request.

Entry points: the coordinator tool ``s2_fetch`` and ``scripts/s2_fetch.py``.
Ingestion, matching, finalize and the query server never import this module and
never make network calls.  S2 data is external evidence stored apart from printed
data (``s2_records``, ``s2_citing``); it never overwrites publication or reference
fields and never overwrites them.  Reference links derived from it are link-only
(``reference_links.origin = 's2'``, written by ``CorpusStore.s2_link_citing``).  Each
citer is identified with a publication like a reference is (``s2_citer_links``,
``CorpusStore.s2_identify_citers``); a citer matching nothing becomes an ``s2_stub``
publication (never edited, merged or promoted).
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .config import Settings
from .corpus import CorpusStore, s2_paper_columns, works_agree

BASE_URL = "https://api.semanticscholar.org/graph/v1"
_EXTRA_FIELDS = ("openAccessPdf,isOpenAccess,citationCount,referenceCount,influentialCitationCount,venue,publicationVenue,"
                 "journal,publicationDate,publicationTypes,fieldsOfStudy,s2FieldsOfStudy,url,abstract")
PAPER_FIELDS = "paperId,externalIds,title,year,authors," + _EXTRA_FIELDS
CITING_FIELDS = "paperId,externalIds,title,year,authors," + _EXTRA_FIELDS  # nested under citingPaper by /citations
BATCH_SIZE = 500
CITING_PAGE = 500
MAX_PDF_BYTES = 100 * 1024 * 1024
MODES = ("resolve", "forward", "enrich_refs", "counts", "preprints", "rematch", "refresh")


class S2Error(RuntimeError):
    """A Semantic Scholar request failed for good (after retries / unauthenticated fallback)."""


class S2Client:
    """Plain urllib client: pacing, retry on 429/5xx, 403 retried unauthenticated."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        opener: Callable[..., Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        base_url: str = BASE_URL,
        max_retries: int = 5,
        backoff: float = 5.0,
        min_interval: float = 1.05,
    ) -> None:
        self.api_key = api_key or None
        self._opener = opener
        self._sleep = sleep
        self._clock = clock
        self.base_url = base_url
        self.max_retries = max_retries
        self.backoff = backoff
        self.min_interval = min_interval
        self._last = None

    def _open(self, request: urllib.request.Request, timeout: float) -> Any:
        return (self._opener or urllib.request.urlopen)(request, timeout=timeout)

    def _pace(self) -> None:
        gap = self.min_interval
        if self._last is not None:
            wait = gap - (self._clock() - self._last)
            if wait > 0:
                self._sleep(wait)
        self._last = self._clock()

    def request(
        self, method: str, path: str, params: dict[str, Any] | None = None,
        body: Any = None, *, missing_ok: bool = False,
    ) -> Any:
        """One paced JSON request to the S2 API; returns the decoded body, or None for a 404 when `missing_ok`.
        Retries 429/5xx and network errors with backoff, drops a rejected API key (403), else raises S2Error."""
        url = self.base_url + path + ("?" + urllib.parse.urlencode(params) if params else "")
        data = json.dumps(body).encode() if body is not None else None
        attempt = 0
        while True:
            headers = {"Accept": "application/json", "User-Agent": "paperclaw-s2/1"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            if self.api_key:
                headers["x-api-key"] = self.api_key
            self._pace()
            request = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with self._open(request, 60) as response:
                    return json.loads(response.read().decode("utf-8"))
            except urllib.error.HTTPError as error:
                status = error.code
                if status == 403 and self.api_key:
                    self.api_key = None  # bad/expired key: unauthenticated from here on, no attempt used
                    continue
                if status == 404 and missing_ok:
                    return None
                if status != 429 and status < 500:
                    raise S2Error(f"S2 HTTP {status} for {method} {path}") from error
                retry_after = error.headers.get("Retry-After") if error.headers else None
                delay = float(retry_after) if retry_after and retry_after.isdigit() else self.backoff * 2 ** attempt
                failure = f"S2 HTTP {status} for {method} {path}"
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as error:
                delay = self.backoff * 2 ** attempt
                failure = f"S2 request failed for {method} {path}: {error}"
            attempt += 1
            if attempt > self.max_retries:
                raise S2Error(f"{failure} (gave up after {self.max_retries} retries)")
            self._sleep(delay)

    def batch(self, paper_ids: list[str], fields: str) -> list[dict[str, Any] | None]:
        """POST /paper/batch in chunks of 500; result aligns with ``paper_ids`` (None = unknown)."""
        out: list[dict[str, Any] | None] = []
        for start in range(0, len(paper_ids), BATCH_SIZE):
            chunk = paper_ids[start:start + BATCH_SIZE]
            result = self.request("POST", "/paper/batch", {"fields": fields}, {"ids": chunk})
            if not isinstance(result, list) or len(result) != len(chunk):
                raise S2Error("S2 batch response does not align with the request")
            out.extend(item if isinstance(item, dict) else None for item in result)
        return out

    def search_match(self, title: str, fields: str) -> dict[str, Any] | None:
        """Best S2 paper for a title (`/paper/search/match`), or None when there is no match."""
        result = self.request("GET", "/paper/search/match", {"query": title, "fields": fields}, missing_ok=True)
        data = (result or {}).get("data") if isinstance(result, dict) else None
        return data[0] if data else None

    def citations(self, s2_id: str, offset: int = 0, limit: int = CITING_PAGE) -> dict[str, Any]:
        """One page of the papers citing an S2 paper: S2's `{"data": [...], "next": offset}` (`{"data": []}` if unknown)."""
        result = self.request(
            "GET", f"/paper/{urllib.parse.quote(s2_id, safe='')}/citations",
            {"fields": CITING_FIELDS, "offset": offset, "limit": limit}, missing_ok=True,
        )
        return result if isinstance(result, dict) else {"data": []}

    def download(self, url: str) -> bytes:
        """Fetch an open-access PDF from a third-party URL (never sends the S2 key)."""
        request = urllib.request.Request(url, headers={"User-Agent": "paperclaw-s2/1", "Accept": "application/pdf"})
        self._pace()
        with self._open(request, 60) as response:
            data = response.read(MAX_PDF_BYTES + 1)
        if len(data) > MAX_PDF_BYTES:
            raise S2Error("PDF larger than the size limit")
        return data


def _record(kind: str, subject_id: str, paper: dict[str, Any] | None, method: str | None, score: float | None, key: str) -> dict[str, Any]:
    if paper is None or not paper.get("paperId"):
        return {"subject_kind": kind, "subject_id": subject_id, "status": "not_found", "request_key": key}
    return {
        "subject_kind": kind, "subject_id": subject_id, "status": "found", "request_key": key,
        "s2_id": paper["paperId"], **s2_paper_columns(paper), "match_method": method, "match_score": score,
    }


def _names(paper: dict[str, Any]) -> list[str]:
    return [a.get("name") for a in paper.get("authors") or [] if isinstance(a, dict) and a.get("name")]


class S2Service:
    """Semantic Scholar jobs on the corpus, run only on explicit request: resolve ids, pull citers, counts,
    refresh and open-access preprint downloads; results are stored in the corpus's S2 tables."""

    def __init__(self, settings: Settings, client: S2Client | None = None, store: CorpusStore | None = None) -> None:
        self.settings = settings
        self.client = client or S2Client(settings.s2_api_key, min_interval=settings.s2_min_interval)
        self.store = store or CorpusStore(settings.corpus_database)

    def run(self, mode: str, ids: list[str] | None = None, force: bool = False, limit: int | None = None, all_: bool = False) -> dict[str, Any]:
        """Run one S2 mode (resolve, enrich_refs, forward, counts, preprints, rematch, refresh) on the given ids or all.
        Returns the stats dict; an S2 error is reported under `error` with earlier progress kept."""
        mode = mode.replace("-", "_")
        if mode not in MODES:
            raise ValueError(f"unknown mode {mode!r}; expected one of {', '.join(MODES)}")
        if limit is not None and limit <= 0:
            raise ValueError("limit must be positive")
        if not self.store.path.is_file():
            raise FileNotFoundError(f"corpus database does not exist: {self.store.path}")
        result: dict[str, Any] = {"mode": mode}
        if mode == "preprints" and not ids and not all_:
            result["error"] = "preprints needs ids (or all=True to download every open-access PDF not yet ingested)"
            return result
        self.store.s2_prepare()
        try:
            if mode == "resolve":
                self._resolve("publication", ids, force, limit, result)
            elif mode == "enrich_refs":
                self._resolve("reference", ids, force, limit, result)
            elif mode == "forward":
                self._forward(ids, force, limit, result)
            elif mode == "counts":
                self._counts(ids, limit, result)
            elif mode == "rematch":
                self._rematch(ids, result)
            elif mode == "refresh":
                self._refresh(ids, limit, result)
            else:
                self._preprints(ids, force, limit, all_, result)
        except S2Error as error:  # progress already saved; report it
            result["error"] = str(error)
        if mode in ("resolve", "forward", "rematch") and (duplicates := self.store.s2_duplicate_seeds()):
            result["duplicate_seeds"] = duplicates  # two publications resolved to one S2 paper
        result["authenticated"] = bool(self.client.api_key) if mode != "rematch" else False
        return result

    # -- resolve / enrich-refs ------------------------------------------------

    def _needs(self, cand: dict[str, Any], force: bool) -> bool:
        status = cand["status"]
        if force or status is None or status == "error":
            return True
        if cand["cached_key"] != cand["request_key"]:
            return True  # DOI/title changed since the lookup: the cached result is stale
        if status == "found":
            return False
        fetched = cand["fetched_at"]
        ttl = timedelta(days=self.settings.s2_not_found_ttl_days)
        return not isinstance(fetched, datetime) or datetime.now(timezone.utc).replace(tzinfo=None) - fetched.replace(tzinfo=None) > ttl

    def _resolve(self, kind: str, ids_filter: list[str] | None, force: bool, limit: int | None, stats: dict[str, Any]) -> None:
        candidates = self.store.s2_candidates(kind, ids_filter)
        todo = [c for c in candidates if self._needs(c, force)]
        if limit:
            todo = todo[:limit]
        stats.update({"kind": kind, "candidates": len(candidates), "requested": len(todo), "found": 0, "not_found": 0, "by_doi": 0, "by_title": 0})
        for start in range(0, len(todo), BATCH_SIZE):
            chunk = todo[start:start + BATCH_SIZE]
            details = self.store.s2_details(kind, [c["subject_id"] for c in chunk])
            rows: list[dict[str, Any]] = []
            try:
                self._resolve_chunk(kind, chunk, details, rows)
            finally:
                self.store.s2_save_records(rows)
                for row in rows:
                    stats[row["status"]] = stats.get(row["status"], 0) + 1
                    if row["status"] == "found":
                        stats["by_" + row["match_method"]] += 1

    def _resolve_chunk(self, kind: str, chunk: list[dict[str, Any]], details: dict[str, dict[str, Any]], rows: list[dict[str, Any]]) -> None:
        with_doi = [c for c in chunk if (details.get(c["subject_id"]) or {}).get("doi") or c["doi"]]
        papers: dict[str, dict[str, Any]] = {}
        if with_doi:
            dois = [c["doi"] or details[c["subject_id"]]["doi"] for c in with_doi]
            for cand, paper in zip(with_doi, self.client.batch([f"DOI:{d}" for d in dois], PAPER_FIELDS), strict=True):
                if paper and paper.get("paperId"):
                    papers[cand["subject_id"]] = paper
        for cand in chunk:
            sid = cand["subject_id"]
            if sid in papers:
                rows.append(_record(kind, sid, papers[sid], "doi", None, cand["request_key"]))
                continue
            info = details.get(sid) or {}
            title = (info.get("title") or "").strip()
            hit = self.client.search_match(title, PAPER_FIELDS) if title else None
            if hit and works_agree(info, {"title": hit.get("title"), "year": hit.get("year"), "authors": _names(hit)}):
                rows.append(_record(kind, sid, hit, "title", hit.get("matchScore"), cand["request_key"]))
            else:
                rows.append(_record(kind, sid, None, None, None, cand["request_key"]))

    # -- forward citations ----------------------------------------------------

    def _forward(self, ids_filter: list[str] | None, force: bool, limit: int | None, stats: dict[str, Any]) -> None:
        """Pull the S2 citers of resolved publications (all pages) unless the stored citers already match S2's count,
        store them, link them to publications and identify them (stubs for unknown ones). Fills `stats`."""
        if ids_filter:
            stats["resolve"] = {}
            self._resolve("publication", ids_filter, False, None, stats["resolve"])
        found = self.store.s2_found("publication", ids_filter)
        if limit:
            found = found[:limit]
        new_total = 0
        done: list[str] = []
        counts: dict[str, int] = {}
        if not force:  # fresh S2 citationCount per paper; falls back to the stored count
            for start in range(0, len(found), BATCH_SIZE):
                chunk = found[start:start + BATCH_SIZE]
                for it, res in zip(chunk, self.client.batch([c["s2_id"] for c in chunk], "citationCount"), strict=True):
                    if res and isinstance(res.get("citationCount"), int):
                        counts[it["subject_id"]] = res["citationCount"]
        try:
            for item in found:
                pid, known = item["subject_id"], self.store.s2_citing_known(item["subject_id"])
                total = counts.get(pid, item.get("citation_count"))
                unresolvable = item.get("citing_unresolvable") or 0
                if not force and isinstance(total, int) and total == len(known) + unresolvable:
                    continue  # stored citing rows (+ citers S2 lists without a paperId) already match S2's count
                fresh: list[dict[str, Any]] = []
                offset = 0
                dropped = 0
                while True:
                    page = self.client.citations(item["s2_id"], offset, CITING_PAGE)
                    raw = [e.get("citingPaper") or {} for e in page.get("data") or []]
                    entries = [e for e in raw if e.get("paperId")]
                    dropped += len(raw) - len(entries)
                    new = [e for e in entries if e["paperId"] not in known]
                    fresh.extend(
                        {**s2_paper_columns(e), "s2_id": e["paperId"], "title": e.get("title"), "year": e.get("year"),
                         "authors": _names(e), "doi": (e.get("externalIds") or {}).get("DOI")}
                        for e in new
                    )
                    nxt = page.get("next")
                    if nxt is None or not raw:
                        break
                    offset = nxt
                self.store.s2_save_citing(pid, fresh)
                self.store.s2_set_unresolvable(pid, dropped)
                new_total += len(fresh)
                done.append(pid)
        finally:
            stats.update({"publications": len(done), "new_citing": new_total})
            stats["links"] = self.store.s2_link_citing(done or None) if done else {"created": 0, "batch_id": None}
            if done:  # citers -> publications (existing, or a reused/new s2_stub); no network
                stats["citers"] = self.store.s2_identify_citers(done)

    def _rematch(self, ids_filter: list[str] | None, stats: dict[str, Any]) -> None:
        """Re-identify stored S2 citers (no network); better targets supersede, e.g. a paper ingested since."""
        stats["citers"] = self.store.s2_identify_citers(ids_filter or None)
        stats["summary"] = self.store.s2_edge_summary()

    def _refresh(self, ids_filter: list[str] | None, limit: int | None, stats: dict[str, Any]) -> None:
        """Re-fetch every S2 field (POST /paper/batch, 500 per request) for all stored S2 ids (or the given ones)."""
        s2_ids = self.store.s2_refresh_targets(ids_filter)
        if limit:
            s2_ids = s2_ids[:limit]
        stats.update({"requested": len(s2_ids), "fetched": 0, "unknown": 0, "records": 0, "citing": 0})
        for start in range(0, len(s2_ids), BATCH_SIZE):
            chunk = s2_ids[start:start + BATCH_SIZE]
            results = self.client.batch(chunk, PAPER_FIELDS)  # saved per chunk: an error keeps earlier progress
            papers = {sid: p for sid, p in zip(chunk, results, strict=True) if p and p.get("paperId")}
            applied = self.store.s2_apply_refresh(papers)
            stats["fetched"] += len(papers)
            stats["unknown"] += len(chunk) - len(papers)
            stats["records"] += applied["records"]
            stats["citing"] += applied["citing"]

    # -- citation counts ------------------------------------------------------

    def _counts(self, ids_filter: list[str] | None, limit: int | None, stats: dict[str, Any]) -> None:
        s2_ids = sorted({r["s2_id"] for kind in ("publication", "reference") for r in self.store.s2_found(kind, ids_filter)})
        if limit:
            s2_ids = s2_ids[:limit]
        stats.update({"requested": len(s2_ids), "updated": 0})
        for start in range(0, len(s2_ids), BATCH_SIZE):
            chunk = s2_ids[start:start + BATCH_SIZE]
            results = self.client.batch(chunk, "citationCount")
            stats["updated"] += self.store.s2_set_counts(
                {sid: p["citationCount"] for sid, p in zip(chunk, results, strict=True) if p and isinstance(p.get("citationCount"), int)}
            )

    # -- preprints ------------------------------------------------------------

    def _preprints(self, ids_filter: list[str] | None, force: bool, limit: int | None, all_: bool, stats: dict[str, Any]) -> None:
        """Download open-access PDFs of S2 papers into the inbox as `s2_<id>.pdf`, skipping ones already in the
        inbox or ingested. With ids, `stats["ids"]` holds one status each; otherwise counts are kept in `stats`."""
        inbox = self.settings.inbox
        staging = self.settings.data / "s2_tmp"
        inbox.mkdir(parents=True, exist_ok=True)
        staging.mkdir(parents=True, exist_ok=True)
        if ids_filter:  # exactly these ids, one status each
            report: dict[str, str] = {}
            stats.update({"ids": report, "downloaded": 0})
            for wanted in ids_filter:
                info = self.store.s2_preprint_status(wanted)
                name = f"s2_{info['s2_id']}.pdf" if info else ""
                if info is None or not info["oa_pdf_url"]:
                    report[wanted] = "no_oa_link"
                elif info["ingested"]:
                    report[wanted] = "already_ingested"
                elif (inbox / name).exists():
                    report[wanted] = "already_in_inbox"
                elif self._processed(name) and not force:
                    report[wanted] = "already_ingested"
                else:
                    try:
                        data = self.client.download(info["oa_pdf_url"])
                    except (S2Error, urllib.error.URLError, OSError, TimeoutError):
                        report[wanted] = "error"
                        continue
                    if not data.startswith(b"%PDF"):
                        report[wanted] = "error"
                        continue
                    temp = staging / (name + ".part")
                    temp.write_bytes(data)
                    os.replace(temp, inbox / name)
                    report[wanted] = "downloaded"
                    stats["downloaded"] += 1
            return
        seen: set[str] = set()
        stats.update({"downloaded": 0, "skipped_existing": 0, "invalid": 0, "failed": 0})
        for target in self.store.s2_preprint_targets(ids_filter):
            if target["s2_id"] in seen:
                continue
            seen.add(target["s2_id"])
            if limit and stats["downloaded"] >= limit:
                break
            name = f"s2_{target['s2_id']}.pdf"
            if (inbox / name).exists() or (not force and self._processed(name)):
                stats["skipped_existing"] += 1
                continue
            try:
                data = self.client.download(target["oa_pdf_url"])
            except (S2Error, urllib.error.URLError, OSError, TimeoutError):
                stats["failed"] += 1
                continue
            if not data.startswith(b"%PDF"):
                stats["invalid"] += 1
                continue
            temp = staging / (name + ".part")
            temp.write_bytes(data)
            os.replace(temp, inbox / name)
            stats["downloaded"] += 1

    def _processed(self, name: str) -> bool:
        processed = self.settings.processed
        return processed.is_dir() and any(processed.rglob(name))
