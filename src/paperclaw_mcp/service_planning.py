"""Creating the tasks of a revision: shards, assignments, prompts."""
from __future__ import annotations

import json
from typing import Any


from .artifacts import sha256
from . import ingest_store
from .patch import (
    addressed_units,
)
from .front_matter import front_matter_scope
from .task_rules import (
    ValidationError,
)
from .service_common import (
    _CHARS_PER_TOKEN,
    _CONTEXT_MARGIN,
    _MAX_ATTEMPTS,
    _PEAK_TARGET_TOKENS,
    _STAGE_ARTIFACTS,
    _STAGE_FACTOR,
    _SYSTEM_PROMPT_CHARS,
    _prompt_file,
)


class TaskPlanningMixin:
    """IngestService part that creates the tasks of a revision: shards, assignments and prompts."""

    @staticmethod
    def _stage_kind(stage: str) -> str:
        return stage.split(":", 1)[0]

    @staticmethod
    def _prompt(stage: str, phase: str = "main") -> str:
        kind = TaskPlanningMixin._stage_kind(stage)
        name = (
            f"bibliography_{phase}"
            if kind == "bibliography"
            else kind
        )
        return _prompt_file(name)

    def _insert_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        stage: str,
        *,
        task_id: str | None = None,
        dependency_task_id: str | None = None,
        ranges: list[dict[str, int]] | None = None,
        state: str = "pending",
        phase: str = "main",
        prompt_phase: str | None = None,
        **columns: Any,
    ) -> str:
        """Insert a task row and link it to the run; returns the task id.

        The artifacts follow from the stage kind (_STAGE_ARTIFACTS), the prompt
        hash from the stage prompt (`prompt_phase` when it differs from `phase`).
        `ranges` is the scope (a task without one has no scope columns); an
        accepted `state` also sets accepted_at. `columns` are further task columns.
        """
        kind = self._stage_kind(stage)
        input_artifact, output_artifact = _STAGE_ARTIFACTS[kind]
        row: dict[str, Any] = {
            "task_id": task_id or self._task_id(database),
            "revision_id": revision_id,
            "stage": stage,
            "state": state,
            "dependency_task_id": dependency_task_id,
            "max_attempts": _MAX_ATTEMPTS,
            "phase": phase,
            "input_artifact": input_artifact,
            "output_artifact": output_artifact,
            "prompt_sha256": sha256(self._prompt(stage, prompt_phase or phase).encode()),
        }
        if ranges is not None:
            row["scope_ranges"] = json.dumps(ranges)
            if ranges:
                row["scope_start"] = min(item["start"] for item in ranges)
                row["scope_end"] = max(item["end"] for item in ranges)
        row.update(columns)
        names = list(row)
        marks = ["CAST(? AS JSON)" if n in ("scope_ranges", "issues") else "?" for n in names]
        if state.startswith("accepted"):
            names.append("accepted_at")
            marks.append("current_timestamp")
        ingest_store.insert_task_row(database, names, marks, list(row.values()))
        ingest_store.link_task_to_run(database, run_id, row["task_id"])
        return row["task_id"]

    def _create_bibliography_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
    ) -> str:
        records = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        ranges = [
            {
                "start": self._unit_line(region["content_start"]),
                "end": self._unit_line(region["content_end"]),
            }
            for region in records["bibliographies"]
        ]
        task_id = self._task_id(database)
        if not ranges:
            self._skip_bibliography(
                database, run_id, revision_id, structure_task_id, task_id
            )
            return task_id
        return self._insert_task(
            database,
            run_id,
            revision_id,
            "bibliography",
            task_id=task_id,
            dependency_task_id=structure_task_id,
            phase="index",
            ranges=ranges,
        )

    def _create_front_matter_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        structure_text: str,
        structure_records: dict[str, Any],
    ) -> str | None:
        """Plan the parallel authors/affiliations task over the front matter of
        ``normalized.txt``: the paper start plus any footnote affiliation ranges
        (no task when the structure leaves no front region)."""
        spans = front_matter_scope(structure_text, structure_records)
        if not spans:
            return None
        return self._insert_task(
            database,
            run_id,
            revision_id,
            "front_matter",
            dependency_task_id=structure_task_id,
            ranges=[{"start": start, "end": end} for start, end in spans],
        )

    def _skip_bibliography(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        task_id: str,
    ) -> None:
        """Complete the bibliography stage for a paper without a reference list."""
        issues = [
            {
                "stage": "bibliography",
                "phase": "index",
                "code": "no_bibliography",
                "units": [],
                "resolution": "stage_skipped",
            }
        ]
        self._insert_task(
            database,
            run_id,
            revision_id,
            "bibliography",
            task_id=task_id,
            dependency_task_id=structure_task_id,
            ranges=[],
            state="accepted_with_warnings",
            phase="enrich",
            prompt_phase="index",
            warning_count=1,
            issues=json.dumps(issues),
        )
        self.store.write_once_text(
            revision_id,
            "normalized.bibliography.txt",
            self.store.read_text(revision_id, "normalized.structure.txt"),
        )
        records = {
            "document": {
                "revision_id": revision_id,
                "stage": "bibliography",
                "status": "skipped_no_bibliography",
            },
            "bibliography_type": {
                "declared": "unknown",
                "observed": "unknown",
                "resolved": "unknown",
                "regions": {},
            },
            "references": [],
            "warnings": [],
        }
        self.store.write_once_text(
            revision_id,
            "bibliography.records.json",
            json.dumps(records, indent=2, sort_keys=True) + "\n",
        )
        citation_tasks = self._create_citation_tasks(
            database, run_id, revision_id, task_id
        )
        self._plan_matching(database, run_id, revision_id, task_id)
        if not citation_tasks:
            self._aggregate_citations(database, revision_id)

    def _create_citation_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> list[str]:
        """Create the `citations:NNNN` tasks after bibliography: the text outside the reference
        regions cut into line ranges that fit one worker's budget, preferring section starts as
        boundaries. Returns the task ids."""
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        units = addressed_units(
            self.store.read_text(revision_id, "normalized.bibliography.txt")
        )
        excluded: set[int] = set()
        for region in structure["bibliographies"]:
            first = self._unit_line(region.get("start_unit") or region["heading_unit"])
            last = self._unit_line(region["content_end"])
            excluded.update(range(first, last + 1))

        table = json.loads(self.store.read_text(revision_id, "bibliography.records.json"))
        fixed = len(self._prompt("citations")) + sum(
            len(ref["printed_text"]) + 12 for ref in table["references"]
        )
        # Context-only reads: each worker also reads the reference region.
        fixed += sum(len(units[n - 1]) + 6 for n in excluded if n <= len(units))
        budget = self._shard_budget_chars("citations", fixed)
        starts = {
            self._unit_line(section["source_units"][0])
            for section in structure["sections"]
            if section.get("source_units")
        }
        ranges = self._plan_shards(
            [len(unit) + 6 for unit in units],
            [line not in excluded for line in range(1, len(units) + 1)],
            budget,
            starts,
        )
        return [
            self._insert_task(
                database,
                run_id,
                revision_id,
                f"citations:{ordinal:04d}",
                dependency_task_id=bibliography_task_id,
                ranges=[{"start": first, "end": last}],
            )
            for ordinal, (first, last) in enumerate(ranges, 1)
        ]

    def _shard_budget_chars(self, kind: str, fixed_chars: int) -> int:
        """Source chars one worker may be given: context tokens minus fixed
        overhead minus margin, divided by the stage's re-emit factor."""
        tokens = min(self.settings.worker_context_tokens, _PEAK_TARGET_TOKENS)
        overhead = (fixed_chars + _SYSTEM_PROMPT_CHARS) / _CHARS_PER_TOKEN
        usable = max((tokens - overhead) * (1 - _CONTEXT_MARGIN), tokens * 0.1)
        return int(usable / _STAGE_FACTOR.get(kind, 1.0) * _CHARS_PER_TOKEN)

    @staticmethod
    def _plan_shards(
        costs: list[int], available: list[bool], budget: int, boundaries: set[int]
    ) -> list[tuple[int, int]]:
        """Line ranges (1-based, inclusive) of at most `budget` chars over the
        available lines; one range per contiguous block when it fits. A cut
        prefers the last section start in the second half of the shard."""
        ranges: list[tuple[int, int]] = []
        start: int | None = None
        used = 0
        for line in range(1, len(costs) + 2):
            ok = line <= len(costs) and available[line - 1]
            if start is not None and ok and used + costs[line - 1] > budget and line > start:
                cut = line
                for candidate in range(line, (start + line) // 2, -1):
                    if candidate in boundaries:
                        cut = candidate
                        break
                ranges.append((start, cut - 1))
                start = cut
                used = sum(costs[start - 1 : line - 1])
            if not ok:
                if start is not None:
                    ranges.append((start, line - 1))
                start, used = None, 0
                continue
            if start is None:
                start, used = line, 0
            used += costs[line - 1]
        return ranges

    @staticmethod
    def _decode_ranges(value: Any) -> list[dict[str, int]]:
        ranges = json.loads(value) if isinstance(value, str) else value
        return list(ranges or [])

    @staticmethod
    def _unit_line(unit: str) -> int:
        return int(unit[1:])

    @classmethod
    def _record_in_ranges(
        cls,
        record: dict[str, Any],
        ranges: list[dict[str, int]],
    ) -> bool:
        lines = [cls._unit_line(unit) for unit in record["source_units"]]
        return bool(lines) and any(
            item["start"] <= min(lines) and max(lines) <= item["end"]
            for item in ranges
        )

    def _create_structured_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        *,
        stage: str,
        dependency_task_id: str,
        ranges: list[dict[str, int]],
    ) -> str:
        return self._insert_task(
            database,
            run_id,
            revision_id,
            stage,
            dependency_task_id=dependency_task_id,
            ranges=ranges,
            format_version=self.task_format,
        )

    def _create_enrichment_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        dependency_task_id: str,
        citations: dict[str, Any],
    ) -> list[str]:
        """Create the enrichment tasks once citations are aggregated: one `citation_contexts` task
        per citation shard that has occurrences, `summaries:paper`, and `summaries:sections:NNNN`
        batches sized to the worker budget. Returns the task ids."""
        created: list[str] = []
        citation_rows = ingest_store.citation_task_scopes(database, revision_id)
        all_ranges: list[dict[str, int]] = []
        context_ordinal = 0
        for citation_task_id, scope_value in citation_rows:
            ranges = self._decode_ranges(scope_value)
            all_ranges.extend(ranges)
            assigned = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            if not assigned:
                continue
            context_ordinal += 1
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"citation_contexts:{context_ordinal:04d}",
                    dependency_task_id=citation_task_id,
                    ranges=ranges,
                )
            )

        if not all_ranges:
            line_count = len(
                addressed_units(
                    self.store.read_text(revision_id, "normalized.citations.txt")
                )
            )
            all_ranges = [{"start": 1, "end": line_count}]

        created.append(
            self._create_structured_task(
                database,
                run_id,
                revision_id,
                stage="summaries:paper",
                dependency_task_id=dependency_task_id,
                ranges=all_ranges,
            )
        )

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        sections = [
            section
            for section in structure["sections"]
            if section.get("role") not in {"references", "bibliography", "front_matter"}
            and section.get("source_units")
        ]
        text_units = addressed_units(
            self.store.read_text(revision_id, "normalized.citations.txt")
        )
        budget = self._shard_budget_chars(
            "summaries", len(self._prompt("summaries"))
        )
        batches: list[list[dict[str, Any]]] = []
        current: list[dict[str, Any]] = []
        current_size = 0
        for section in sections:
            section_size = sum(
                len(text_units[self._unit_line(u) - 1]) + 6
                for u in section["source_units"]
            )
            if current and current_size + section_size > budget:
                batches.append(current)
                current, current_size = [], 0
            current.append(section)
            current_size += section_size
        if current:
            batches.append(current)

        for ordinal, batch in enumerate(batches, 1):
            ranges = [
                {
                    "start": self._unit_line(section["source_units"][0]),
                    "end": self._unit_line(section["source_units"][-1]),
                }
                for section in batch
            ]
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"summaries:sections:{ordinal:04d}",
                    dependency_task_id=dependency_task_id,
                    ranges=ranges,
                )
            )
        return created

    def _structured_assignment(
        self,
        revision_id: str,
        stage: str,
        ranges: list[dict[str, int]],
    ) -> dict[str, Any]:
        """The assignment payload of a citation_contexts or summaries task: the occurrences and
        their references, or the sections (paper or sections kind), that fall in the task's ranges."""
        kind = self._stage_kind(stage)
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        if kind == "citation_contexts":
            citations = json.loads(
                self.store.read_text(revision_id, "citations.json")
            )
            occurrences = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            wanted = {
                reference_id
                for occurrence in occurrences
                for reference_id in occurrence.get("reference_ids", [])
            }
            return {
                "kind": "citation_contexts",
                "occurrences": occurrences,
                "references": [
                    {
                        "reference_id": reference["reference_id"],
                        "handle": reference["handle"],
                        "printed_text": reference.get("printed_text"),
                    }
                    for reference in citations.get("references", [])
                    if reference["reference_id"] in wanted
                ],
            }
        if kind == "summaries":
            assignment_kind = "paper" if stage == "summaries:paper" else "sections"
            sections = [
                section
                for section in structure["sections"]
                if section.get("role") not in {"references", "bibliography", "front_matter"}
                and self._record_in_ranges(section, ranges)
            ]
            return {
                "kind": assignment_kind,
                "revision_id": revision_id,
                "sections": sections,
            }
        raise ValidationError(f"unsupported structured task stage: {stage}")
