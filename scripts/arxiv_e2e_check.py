#!/usr/bin/env python3
"""Ingest one arXiv bundle into a COPY of the live corpus and report the links.

Needs network + the `claude` CLI (server-dispatched `claude -p` workers).
Never touches the live data/: the corpus is copied into a fresh root.
  uv run python scripts/arxiv_e2e_check.py [--dry-run] [--keep]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(REPO / "tests"))

from paperclaw_mcp.arxiv import file_stem  # noqa: E402

BUNDLE = (
    "/private/tmp/claude-501/-Users-jhurt-Documents-claw-testing-PaperClaw-mcp/"
    "fcc4ffc7-43d5-4393-9662-a357a2c99190/scratchpad/arxiv_2011.08073.tar.gz"
)
ARXIV = "2011.08073"
S2 = "659c7a93a05b96dc803bb86e5522369bdeb173fa"
TITLE = "Analyzing Sustainability Reports Using Natural Language Processing"
DEADLINE = 30 * 60


def peak_context(stream: str) -> int:
    peak = 0
    for line in stream.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        usage = (event.get("message") or {}).get("usage")
        if event.get("type") == "assistant" and usage:
            peak = max(peak, usage.get("input_tokens", 0)
                       + usage.get("cache_read_input_tokens", 0)
                       + usage.get("cache_creation_input_tokens", 0))
    return peak


def cost_of(stream: str) -> float:
    for line in reversed(stream.splitlines()):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("type") == "result":
            return float(event.get("total_cost_usd") or 0)
    return 0.0


def turns_of(stream: str) -> int:
    return sum(1 for line in stream.splitlines() if '"type":"assistant"' in line.replace(" ", ""))


def setup(args: argparse.Namespace) -> Path:
    root = Path(args.root)
    if root.exists():
        shutil.rmtree(root)
    (root / "data").mkdir(parents=True)
    (root / "inbox").mkdir()
    shutil.copy2(REPO / "data" / "corpus.duckdb", root / "data" / "corpus.duckdb")  # read-only on live
    data = Path(args.bundle).read_bytes()
    name = file_stem(args.arxiv_id, 1) + (".tar.gz" if data[:2] == b"\x1f\x8b" else ".tex")
    meta = {
        "arxiv_id": args.arxiv_id, "version": 1, "title": TITLE, "kind": "source",
        "s2_id": args.s2_id, "publication_id": f"s2_{args.s2_id}",
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sha256": sha256(data).hexdigest(),
    }
    (root / "inbox" / (name + ".meta.json")).write_text(
        json.dumps(meta, indent=1, sort_keys=True), encoding="utf-8")
    (root / "inbox" / name).write_bytes(data)
    print(f"root {root}; inbox/{name}")
    return root


def ingest(root: Path) -> tuple[dict, str]:
    os.environ.update({
        "PAPERCLAW_PROJECT_ROOT": str(root),
        "PAPERCLAW_CORPUS_DATABASE": str(root / "data" / "corpus.duckdb"),
        "PAPERCLAW_AUTO_FINALIZE": "1",
        "MAX_MCP_OUTPUT_TOKENS": "200000",
    })
    from paperclaw_mcp.config import Settings
    from paperclaw_mcp.service import IngestService

    settings = Settings(root)
    if not settings.claude_bin:
        raise SystemExit("claude CLI not found (set PAPERCLAW_CLAUDE_BIN)")
    service = IngestService(settings)
    run_id = service.ingest(dispatch="server")["run_id"]
    end, last = time.monotonic() + DEADLINE, {}
    try:
        while time.monotonic() < end:
            reply = service.ingest_continue(run_id, [], wait_seconds=10)  # text reply
            action = reply.rsplit("next: ", 1)[-1].strip()
            if action == "poll":
                continue
            last = {"text": reply, "action": action}
            print(reply, flush=True)
            if action in {"done", "decide", "dispatcher_stalled", "nothing_to_do"}:
                break
        else:
            print("TIMEOUT after 30 min")
    finally:
        service.dispatcher.stop()
    return last, run_id


def short(text: object, n: int = 60) -> str:
    return (str(text or "")[:n]).replace("\n", " ")


def report(root: Path, run_id: str | None) -> None:
    import duckdb

    con = duckdb.connect(str(root / "data" / "corpus.duckdb"), read_only=True)
    q = lambda sql, p=(): con.execute(sql, list(p)).fetchall()  # noqa: E731
    ids = q("SELECT publication_id FROM publication_identifiers WHERE scheme='arxiv' AND value LIKE ?",
            [ARXIV + "%"])
    pub = ids[0][0] if ids else None
    if pub is None:
        rows = q("SELECT publication_id FROM publications WHERE lower(title)=lower(?) AND state <> 's2_stub'", [TITLE])
        pub = rows[0][0] if rows else None
    print("\n== new publication ==")
    if pub is None:
        print("NOT FOUND in corpus (not finalized)")
    else:
        t = q("SELECT title, state FROM publications WHERE publication_id=?", [pub])[0]
        print(f"{pub} | {short(t[0], 80)} | state={t[1]}")
        for scheme, value, source in q(
                "SELECT scheme, value, source FROM publication_identifiers WHERE publication_id=? ORDER BY 1", [pub]):
            print(f"  id {scheme}={value} ({source})")
        refs = q("SELECT reference_id FROM bibliography_references WHERE publication_id=?", [pub])
        links = q("""SELECT p.title, p.state, l.method, l.confidence, l.score FROM reference_links l
                     JOIN bibliography_references r ON r.reference_id=l.reference_id
                     JOIN publications p ON p.publication_id=l.publication_id
                     WHERE r.publication_id=? AND l.status='accepted' ORDER BY p.state, p.title""", [pub])
        stubs = [x for x in links if x[1] == "s2_stub"]
        print(f"\n== outgoing == {len(refs)} references; linked: {len(links) - len(stubs)} "
              f"to finalized/legacy, {len(stubs)} to s2_stubs")
        for title, state, method, conf, score in links:
            print(f"  [{state}] {short(title)} | {method} | {conf} | {score}")
    print(f"\n== incoming s2_citer_links for {S2[:8]}... ==")
    for pid, state, method, conf, status, title in q(
            """SELECT k.publication_id, p.state, k.method, k.confidence, k.status, p.title
               FROM s2_citer_links k LEFT JOIN publications p ON p.publication_id=k.publication_id
               WHERE k.s2_id=? ORDER BY k.created_at""", [S2]):
        print(f"  -> {pid} [{state}] {method} {conf} {status} {short(title)}")
    stub = q("SELECT state FROM publications WHERE publication_id=?", [f"s2_{S2}"])
    print(f"  stub s2_{S2[:8]}... exists: {bool(stub)} {stub[0][0] if stub else ''}")
    if pub:
        inc = q("""SELECT r.publication_id, pp.title, l.method, l.confidence FROM reference_links l
                   JOIN bibliography_references r ON r.reference_id=l.reference_id
                   LEFT JOIN publications pp ON pp.publication_id=r.publication_id
                   WHERE l.publication_id=? AND l.status='accepted' AND r.publication_id<>?""", [pub, pub])
        print(f"\n== reference_links from other papers to it: {len(inc)} ==")
        for cid, title, method, conf in inc:
            print(f"  {cid} {short(title)} | {method} | {conf}")
    con.close()

    work = root / "data" / "debug"
    wdb = root / "data" / "paperclaw.duckdb"
    if wdb.exists():
        db = duckdb.connect(str(wdb), read_only=True)
        print("\n== workers ==")
        print(f"{'task':<14}{'stage':<18}{'turns':>6}{'peak ctx':>10}{'cost $':>9}")
        total = 0.0
        for task_id, stage in db.execute("SELECT task_id, stage FROM tasks ORDER BY stage").fetchall():
            logs = list(work.rglob(f"{task_id}.jsonl"))
            if not logs:
                continue
            s = logs[0].read_text(encoding="utf-8", errors="replace")
            c = cost_of(s)
            total += c
            print(f"{task_id:<14}{stage:<18}{turns_of(s):>6}{peak_context(s):>10}{c:>9.3f}")
        print(f"total cost ${total:.3f}")
        print("\n== auto-finalize ==")
        held = db.execute("SELECT revision_id, comment FROM revision_comments WHERE kind='needs_review'").fetchall() \
            if db.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='revision_comments'").fetchone()[0] else []
        print("held: " + ("; ".join(f"{r}: {c}" for r, c in held) if held else "no (not held)"))
        print("revisions: " + ", ".join(f"{s}" for (s,) in db.execute("SELECT status FROM revisions").fetchall()))
        db.close()
    else:
        print("\n(no workflow db: no workers ran)")


def main() -> int:
    global ARXIV, S2
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bundle", default=BUNDLE)
    ap.add_argument("--arxiv-id", default=ARXIV)
    ap.add_argument("--s2-id", default=S2)
    ap.add_argument("--root", default=str(Path(os.environ.get("TMPDIR", tempfile.gettempdir())) / "arxiv-e2e"))
    ap.add_argument("--keep", action="store_true", help="keep the root afterwards")
    ap.add_argument("--dry-run", action="store_true", help="set up and report only; no workers")
    args = ap.parse_args()
    ARXIV, S2 = args.arxiv_id, args.s2_id
    root = setup(args)
    run_id, failed = None, False
    if not args.dry_run:
        try:
            last, run_id = ingest(root)
            print("final action:", last.get("action"))
            failed = last.get("action") in {None, "dispatcher_stalled"}
        except Exception as exc:  # noqa: BLE001
            print(f"INGESTION FAILED: {exc!r}")
            failed = True
        if not failed:
            from paperclaw_mcp.corpus import CorpusStore
            print("s2_identify_citers:", CorpusStore(root / "data" / "corpus.duckdb").s2_identify_citers())
    report(root, run_id)
    if not (args.keep or args.dry_run):
        print(f"\n(root kept at {root}; delete it yourself)")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
