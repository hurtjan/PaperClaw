"""Matching tasks: planning, payloads, decisions."""
from __future__ import annotations

import json
import time
from typing import Any

import duckdb

from .artifacts import sha256
from . import ingest_store, matching
from .service_common import (
    _LOG,
    _MAX_ATTEMPTS,
)


class MatchingMixin:
    """IngestService part for matching: planning offers against the corpus, tasks and decisions."""

    def _plan_matching(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> str:
        """Score references and the paper itself, write frozen offers and the
        auto/none decisions, and create ``matching:NNNN`` tasks for the review
        band. Returns ``planned`` or ``pending`` (corpus locked)."""
        if ingest_store.self_decision_exists(database, revision_id):
            return "planned"
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        references = matching.reference_records(catalog)
        own = matching.metadata_record(structure, target_id="self")
        probes = [*references, *([own] if own else [])]
        try:
            corpus_targets, published = self._corpus_targets(probes)
        except (duckdb.IOException, duckdb.ConnectionException) as error:
            _LOG.warning(
                "corpus unavailable for matching of %s: %s", revision_id, error
            )
            ingest_store.mark_matching_pending(database, revision_id)
            return "pending"
        index = matching.TargetIndex(
            [*corpus_targets, *self._run_targets(database, revision_id, published)]
        )

        items: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is not None:
            items.append(("self", "self", "self", own))
        items.extend(
            ("forward", ref["reference_id"], ref["handle"], ref)
            for ref in references
        )
        review: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is None:
            ingest_store.insert_no_self_decision(database, revision_id)
        for direction, item_id, handle, record in items:
            result = matching.match_reference(record, index)
            for offer in result["offers"]:
                stored = matching.stored_offer(offer)
                ingest_store.insert_match_candidate(
                    database,
                    revision_id,
                    direction,
                    item_id,
                    stored["target_id"],
                    stored["score"],
                    json.dumps(stored["signals"]),
                    json.dumps(
                        {
                            "title": offer["title"],
                            "authors": offer["authors"],
                            "year": offer["year"],
                            "doi": offer["doi"],
                        }
                    ),
                    stored["rank"],
                )
            if result["decision"] == "review":
                review.append((direction, item_id, handle, record))
                continue
            best = result["candidates"][0] if result["candidates"] else None
            auto = result["decision"] == "auto" and best is not None
            ingest_store.insert_auto_match_decision(
                database,
                revision_id,
                direction,
                item_id,
                "match" if auto else "none",
                best["target_id"] if auto else None,
                matching.auto_confidence(best["signals"]) if auto else None,
                result["score"],
                json.dumps(matching.signal_payload(best) if best else {}),
            )

        self._create_matching_tasks(
            database, run_id, revision_id, bibliography_task_id, review
        )
        ingest_store.mark_enriching(database, revision_id)
        if not review:
            self._aggregate_matching(database, revision_id)
        return "planned"

    def _create_matching_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
        review: list[tuple[str, str, str, dict[str, Any]]],
    ) -> None:
        """Shard the review-band items into ``matching:NNNN`` tasks."""
        first_stage = 0
        for ordinal in range(0, len(review), matching.MAX_SHARD_REFERENCES):
            first_stage += 1
            shard = review[ordinal : ordinal + matching.MAX_SHARD_REFERENCES]
            stage = f"matching:{first_stage:04d}"
            lines = sorted(
                bounds
                for _, _, _, record in shard
                if (bounds := matching.source_line_bounds(record.get("source_units") or ()))
            )
            ranges: list[dict[str, int]] = []
            for start, end in lines:
                if ranges and start <= ranges[-1]["end"] + 1:
                    ranges[-1]["end"] = max(ranges[-1]["end"], end)
                else:
                    ranges.append({"start": start, "end": end})
            task_id = self._task_id(database)
            ingest_store.insert_matching_task(
                database,
                task_id,
                revision_id,
                stage,
                bibliography_task_id,
                _MAX_ATTEMPTS,
                ranges[0]["start"] if ranges else None,
                ranges[-1]["end"] if ranges else None,
                json.dumps(ranges),
                sha256(self._prompt("matching").encode()),
            )
            ingest_store.link_task_to_run(database, run_id, task_id)
            for position, (direction, item_id, handle, _) in enumerate(shard):
                ingest_store.insert_match_assignment(
                    database, revision_id, stage, direction, item_id, handle, position
                )

    def _plan_pending_matching(
        self, database: Any, run_id: str, *, only_run: bool, force: bool = True
    ) -> None:
        """Plan (or retry) matching for revisions that have no self decision yet:
        ready revisions from before the matching stage and revisions deferred
        because the corpus was locked."""
        rows = ingest_store.revisions_awaiting_matching(database, run_id, only_run)
        for revision_id, status in rows:
            bibliography = ingest_store.accepted_bibliography_task(database, revision_id)
            if bibliography is None or not self.store.revision_path(
                revision_id, "bibliography.records.json"
            ).is_file():
                continue
            if status == "matching_pending" and not force:
                last = self._matching_attempts.get(revision_id)
                if (
                    last is not None
                    and time.monotonic() - last < self.matching_retry_seconds
                ):
                    continue
            self._matching_attempts[revision_id] = time.monotonic()
            if status != "matching_pending":
                ingest_store.mark_matching_pending(database, revision_id)
            self._plan_matching(database, run_id, revision_id, bibliography[0])

    @staticmethod
    def _shard_items(
        database: Any, revision_id: str, stage: str
    ) -> tuple[list[tuple[str, str, str]], dict[str, list[dict[str, Any]]]]:
        """Assigned ``(direction, item_id, handle)`` rows and their frozen offers."""
        assigned = [
            (row[0], row[1], row[2])
            for row in ingest_store.match_assignment_rows(database, revision_id, stage)
        ]
        offers: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            offers[handle] = [
                {
                    "target_id": row[0],
                    "score": row[1],
                    "signals": _json_column(row[2]),
                    "target": _json_column(row[3]),
                    "rank": row[4],
                }
                for row in ingest_store.match_candidate_rows(
                    database, revision_id, direction, item_id
                )
            ]
        return assigned, offers

    def _validate_matching(
        self,
        revision_id: str,
        content: str,
        shard: tuple[list[tuple[str, str, str]], dict[str, list[dict[str, Any]]]],
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        assigned, offers = shard
        return matching.accept_match_decisions(
            [{"handle": handle, "reference_id": item_id} for _, item_id, handle in assigned],
            content,
            revision_id,
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
        )

    def _degrade_matching(
        self,
        revision_id: str,
        content: str,
        shard: tuple[list[tuple[str, str, str]], dict[str, list[dict[str, Any]]]],
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        """Out of attempts: keep every valid worker line; the server decides the
        rest from the stored top score (>= 6.0 match, else no link)."""
        assigned, offers = shard
        decisions, _ = matching.validate_decisions(
            matching.split_decision_lines(content),
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
            require_coverage=False,
        )
        records: list[dict[str, Any]] = []
        lines: list[str] = []
        for _, item_id, handle in assigned:
            decision = decisions.get(handle)
            if decision is not None:
                origin = "worker"
            else:
                kind, target_id = matching.degraded_decision(offers.get(handle, ()))
                best = matching._best_offer(offers.get(handle, ()))
                top = next(
                    (o for o in offers.get(handle, ()) if o["target_id"] == target_id),
                    best,
                )
                decision = {
                    "decision": kind,
                    "target_id": target_id,
                    "confidence": None,
                    "score": float(top.get("score", 0.0)) if top else 0.0,
                    "signals": dict(top.get("signals") or {}) if top else {},
                }
                origin = "degraded"
            records.append(
                {
                    "reference_id": item_id,
                    "handle": handle,
                    "decision": decision["decision"],
                    "target_id": decision["target_id"],
                    "confidence": decision["confidence"],
                    "score": decision["score"],
                    "signals": decision["signals"],
                    "origin": origin,
                }
            )
            lines.append(
                matching.decision_line(
                    handle,
                    decision["decision"],
                    decision["target_id"],
                    decision["confidence"],
                )
            )
        matched = sum(item["decision"] == "match" for item in records)
        result = {
            "document": self._document(
                revision_id, "matching", "complete_with_degraded"
            ),
            "decisions": records,
        }
        metrics = {
            "assigned_references": len(assigned),
            "match_decisions": len(records),
            "matched": matched,
            "unmatched": len(records) - matched,
        }
        return "".join(f"{line}\n" for line in lines), result, metrics

    @staticmethod
    def _record_match_decisions(
        database: Any, revision_id: str, records: list[dict[str, Any]]
    ) -> None:
        for record in records:
            ingest_store.insert_match_decision_once(
                database,
                revision_id,
                "self" if record["handle"] == "self" else "forward",
                record["reference_id"],
                record["decision"],
                record["target_id"],
                record["origin"],
                record["confidence"],
                record["score"],
                json.dumps(record["signals"]),
            )

    def _matching_payload(
        self, database: Any, revision_id: str, stage: str
    ) -> dict[str, Any]:
        """``references`` and per-handle ``candidates`` for a ``get_task``."""
        assigned, offers = self._shard_items(database, revision_id, stage)
        catalog = {
            item["reference_id"]: item
            for item in matching.reference_records(
                json.loads(
                    self.store.read_text(revision_id, "bibliography.records.json")
                )
            )
        }
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        own = matching.metadata_record(structure, target_id="self")
        references: list[dict[str, Any]] = []
        candidates: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            if direction == "self":
                references.append(
                    {
                        "handle": "self",
                        "kind": "this_paper",
                        "title": own["title"] if own else "",
                        "authors": own["authors"] if own else [],
                        "year": own["year"] if own else None,
                        "doi": own["doi"] if own else None,
                        "arxiv": own["arxiv"] if own else None,
                    }
                )
            else:
                record = catalog.get(item_id, {})
                references.append(
                    {
                        "handle": handle,
                        "reference_id": item_id,
                        "printed_text": record.get("printed_text", ""),
                        "fields": record.get("fields", {}),
                        "source_units": record.get("source_units", []),
                    }
                )
            candidates[handle] = [
                {
                    "target_id": offer["target_id"],
                    "rank": offer["rank"],
                    "score": offer["score"],
                    "signals": (offer["signals"] or {}).get("flags", []),
                    "title_sim_band": (offer["signals"] or {}).get("title_sim_band"),
                    "authors_shared": (offer["signals"] or {}).get("authors_shared", []),
                    "year_diff": (offer["signals"] or {}).get("year_diff"),
                    **(offer["target"] or {}),
                }
                for offer in offers[handle]
            ]
        return {"references": references, "candidates": candidates}

    def _aggregate_matching(
        self, database: Any, revision_id: str
    ) -> tuple[bool, dict[str, int] | None]:
        """Write the write-once ``matches.json`` once every item is decided."""
        states = ingest_store.matching_task_states(database, revision_id)
        if any(state not in {"accepted", "accepted_with_warnings"} for state in states):
            return False, None
        if ingest_store.undecided_match_item_exists(database, revision_id):
            return False, None
        rows = ingest_store.match_decision_rows(database, revision_id)
        if not any(row[0] == "self" for row in rows):
            return False, None
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        order = {
            item["reference_id"]: ordinal
            for ordinal, item in enumerate(catalog["references"])
        }
        handles = {item["reference_id"]: item["handle"] for item in catalog["references"]}
        rows.sort(key=lambda row: (row[0] != "self", order.get(row[1], 0)))
        decisions = [
            {
                "direction": direction,
                "item_id": item_id,
                "handle": "self" if direction == "self" else handles.get(item_id),
                "decision": decision,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
                "signals": self._json_column(signals),
            }
            for direction, item_id, decision, target_id, origin, confidence, score, signals in rows
        ]
        forward = [item for item in decisions if item["direction"] == "forward"]
        self_item = next(item for item in decisions if item["direction"] == "self")
        summary = {
            "forward_items": len(forward),
            "matched": sum(item["decision"] == "match" for item in forward),
            "unmatched": sum(item["decision"] == "none" for item in forward),
            "auto": sum(item["origin"] == "auto" for item in forward),
            "worker": sum(item["origin"] == "worker" for item in forward),
            "degraded": sum(item["origin"] == "degraded" for item in forward),
            "probable": sum(
                item["decision"] == "match" and item["confidence"] == "probable"
                for item in forward
            ),
            "self_match": self_item["target_id"] if self_item["decision"] == "match" else None,
        }
        output = {
            "document": self._document(
                revision_id,
                "matching",
                "complete_with_degraded"
                if summary["degraded"] or self_item["origin"] == "degraded"
                else "complete",
            ),
            "summary": summary,
            "decisions": decisions,
        }
        self._write_json_once(revision_id, "matches.json", output)
        self._complete_revision(database, revision_id)
        return True, {
            "match_decisions": len(decisions),
            "matched": summary["matched"],
            "unmatched": summary["unmatched"],
        }

    @staticmethod
    def _match_review(database: Any, revision_id: str) -> dict[str, Any] | None:
        """Counts by origin/decision, every probable match and the self result."""
        rows = ingest_store.match_review_rows(database, revision_id)
        if not rows:
            return None
        counts: dict[str, int] = {}
        probable: list[dict[str, Any]] = []
        self_match: dict[str, Any] | None = None
        for direction, item_id, decision, target_id, origin, confidence, score in rows:
            key = f"{origin}_{decision}"
            counts[key] = counts.get(key, 0) + 1
            entry = {
                "item_id": item_id,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
            }
            if direction == "self":
                self_match = {"decision": decision, **entry}
            elif decision == "match" and confidence == "probable":
                probable.append(entry)
        return {
            "counts": counts,
            "probable": probable,
            "self": self_match,
        }


def _json_column(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value
