#!/usr/bin/env python3
"""ONE-OFF (step 5b repair; archive at the P7 cleanup): create the reference links the `rev:` bug lost.

Before the rev-target fix, a forward match decision on `rev:<X>` where X is a legacy re-run (target mode)
was mapped to a non-existent `pub_<X>` and, when X had finalized first, silently never linked. This finds
such decisions of already-finalized revisions whose reference has no link and links them to X's target
publication through the normal corpus link path (`add_reference_link`), in one new link batch per citing
revision (so the transplant carries them with that revision). Dry run by default; --apply writes.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from paperclaw_mcp.corpus import CorpusStore, _id, _json, add_reference_link, assert_link_invariants  # noqa: E402


def find_lost(corpus: Path, workflow: Path) -> list[dict]:
    wf = duckdb.connect(str(workflow), read_only=True)
    try:
        rows = wf.execute(
            """SELECT d.revision_id, d.item_id, d.origin, d.confidence, d.score, CAST(d.signals AS VARCHAR),
                      d.target_id, r.target_publication_id
               FROM match_decisions d JOIN revisions r ON r.revision_id = substr(d.target_id, 5)
               WHERE d.direction = 'forward' AND d.decision = 'match' AND d.target_id LIKE 'rev:%'
                 AND r.target_publication_id IS NOT NULL ORDER BY d.revision_id, d.item_id"""
        ).fetchall()
    finally:
        wf.close()
    con = duckdb.connect(str(corpus), read_only=True)
    try:
        lost = []
        for rev, ref, origin, confidence, score, signals, target, pub in rows:
            ok = (
                con.execute("SELECT 1 FROM publications WHERE publication_id = ?", [pub]).fetchone()
                and con.execute("SELECT 1 FROM publication_revisions WHERE revision_id = ?", [rev]).fetchone()
                and con.execute("SELECT 1 FROM bibliography_references WHERE reference_id = ?", [ref]).fetchone()
                and not con.execute("SELECT 1 FROM reference_links WHERE accepted_reference_id = ?", [ref]).fetchone()
            )
            if ok:
                lost.append({"revision_id": rev, "reference_id": ref, "origin": origin, "confidence": confidence,
                             "score": score, "signals": signals, "target_id": target, "publication_id": pub})
        return lost
    finally:
        con.close()


def apply_links(corpus: Path, lost: list[dict]) -> None:
    store = CorpusStore(corpus)
    with store._connection() as con:
        for rev in dict.fromkeys(item["revision_id"] for item in lost):
            batch_id = _id("batch", rev, "rev_link_repair")
            items = [i for i in lost if i["revision_id"] == rev]
            counts = {"created": len(items), "origin": "rev_link_repair"}
            con.execute("INSERT INTO link_batches(batch_id, kind, revision_id, counts) VALUES (?, 'finalize', ?, CAST(? AS JSON))",
                        [batch_id, rev, _json(counts)])
            for i in items:
                add_reference_link(con, reference_id=i["reference_id"], publication_id=i["publication_id"],
                                   method=CorpusStore._method(i["origin"], i["signals"]), origin=i["origin"],
                                   confidence=i["confidence"], score=i["score"], batch_id=batch_id)
        assert_link_invariants(con)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--corpus", required=True, type=Path)
    ap.add_argument("--workflow", required=True, type=Path)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", type=Path, dest="out")
    args = ap.parse_args()
    lost = find_lost(args.corpus, args.workflow)
    if args.apply and lost:
        apply_links(args.corpus, lost)
    report = {"mode": "apply" if args.apply else "dry_run", "found": len(lost), "links": lost}
    if args.out:
        args.out.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({"mode": report["mode"], "found": len(lost)}))
    for i in lost:
        print(f"{i['revision_id']} {i['reference_id']} -> {i['publication_id']} ({i['origin']}, {i['confidence']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
