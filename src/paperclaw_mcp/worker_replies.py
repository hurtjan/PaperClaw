"""Pure helpers that shape what a worker sees: diagnostics turned into compact
per-line items with fix instructions, and the wire form of an assignment."""

from __future__ import annotations

from typing import Any
import difflib
import json
import os

from .diagnostic_fixes import CONFIRM_WHEN, DIAGNOSTIC_FIXES, VISIBLE_TEXT_CODES
from .diagnostics import CONFIRMABLE_CODES
from .markup import strip_markers

_MAX_REPLY_DIAGNOSTICS = 12
_MAX_DIAGNOSTIC_STRING = 300
_EXAMPLE_KEYS = frozenset(
    {
        "line",
        "source_line",
        "expected_text",
        "diverges_at",
        "expected_around",
        "submitted_around",
        "matches_at",
        "citation",
        "closest_source_text",
        "closest_at",
        "note",
        "nearest_nonempty",
    }
)
_ANCHOR_WINDOW = 40
_ANCHOR_CODES = frozenset({"source_anchor_missing", "source_anchor_ambiguous"})


def _unit_number(unit: Any) -> int | None:
    """12 for "L12"; None for anything that is not an L-unit."""
    if isinstance(unit, str) and unit.startswith("L") and unit[1:].isdigit():
        return int(unit[1:])
    return None


def _compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _shorten(value: Any) -> Any:
    if isinstance(value, str) and len(value) > _MAX_DIAGNOSTIC_STRING:
        return value[:_MAX_DIAGNOSTIC_STRING] + "..."
    if isinstance(value, list):
        return [_shorten(v) for v in value[:8]]
    if isinstance(value, dict):
        return {
            k: v if k == "instruction" else _shorten(v) for k, v in value.items()
        }
    return value


def _compact_diagnostics(
    items: list[dict[str, Any]], limit: int = _MAX_REPLY_DIAGNOSTICS
) -> list[dict[str, Any]]:
    """Group per-line diagnostics that share check, cause and instruction
    (code + collapsed line runs + count + two examples), then bound the list."""
    groups: dict[str, list[dict[str, Any]]] = {}
    out: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("line"), str):
            key = json.dumps(
                [item.get("check"), item.get("cause"), item.get("instruction")],
                sort_keys=True,
                default=str,
            )
            groups.setdefault(key, []).append(item)
        else:
            out.append(item)
    for members in groups.values():
        if len(members) == 1:
            out.append(members[0])
            continue
        first = members[0]
        entry: dict[str, Any] = {k: first[k] for k in ("check", "cause") if k in first}
        entry["lines"] = _line_runs([m["line"] for m in members])
        entry["count"] = len(members)
        entry["examples"] = [
            {k: v for k, v in m.items() if k in _EXAMPLE_KEYS} for m in members[:2]
        ]
        if "instruction" in first:
            entry["instruction"] = first["instruction"]
        out.append(entry)
    kept = [_shorten(item) for item in out[:limit]]
    if len(out) > limit:
        kept.append(
            {
                "omitted_diagnostics": len(out) - limit,
                "total_diagnostics": len(out),
                "note": "Fix these first, then resubmit; more may appear.",
            }
        )
    return kept


def _first_line(diagnostic: dict[str, Any]) -> int:
    """Source line number of the diagnostic's first unit (1 when it has none)."""
    units = diagnostic.get("units") or []
    number = _unit_number(units[0]) if units else None
    return 1 if number is None else number


def _position(source: str, first_line: int, offset: int) -> str:
    """"L<line>:<column>" of a character offset into a source excerpt."""
    line = source.count("\n", 0, offset)
    column = offset - (source.rfind("\n", 0, offset) + 1)
    return f"L{first_line + line}:{column}"


def _around(source: str, at: int, received: str, common: int) -> dict[str, str]:
    return {
        "expected_around": source[max(0, at - _ANCHOR_WINDOW) : at + _ANCHOR_WINDOW],
        "submitted_around": received[
            max(0, common - _ANCHOR_WINDOW) : common + _ANCHOR_WINDOW
        ],
    }


def _anchor_detail(diagnostic: dict[str, Any]) -> dict[str, Any]:
    """Where a submitted fragment stops matching (or where it matches twice)."""
    source = diagnostic.get("source_text")
    received = diagnostic.get("received")
    if not isinstance(source, str) or not isinstance(received, str) or not received:
        return {}
    first_line = _first_line(diagnostic)
    if diagnostic.get("code") == "source_anchor_ambiguous":
        places = []
        position = source.find(received)
        while position >= 0 and len(places) < 20:
            places.append(_position(source, first_line, position))
            position = source.find(received, position + 1)
        return {"matches_at": places}
    low, high = 0, len(received)
    while low < high:  # longest prefix of the submission found in the source
        mid = (low + high + 1) // 2
        if received[:mid] in source:
            low = mid
        else:
            high = mid - 1
    at = source.find(received[:low]) + low if low else 0
    return {
        "diverges_at": f"submitted char {low}, source {_position(source, first_line, at)}",
        **_around(source, at, received, low),
    }


def _closest_detail(diagnostic: dict[str, Any]) -> dict[str, Any]:
    """Closest source text to a submitted quote that matches nowhere exactly."""
    source = diagnostic.get("source_text")
    received = diagnostic.get("received")
    if not isinstance(source, str) or not isinstance(received, str):
        return {}
    if not source.strip() or not received:
        return {}
    match = difflib.SequenceMatcher(None, source, received, autojunk=False).find_longest_match(
        0, len(source), 0, len(received)
    )
    start = max(0, min(match.a - match.b, len(source) - 1))
    closest = source[start : start + len(received)]
    common = len(os.path.commonprefix([closest, received]))
    return {
        "closest_source_text": closest[:300],
        "closest_at": _position(source, _first_line(diagnostic), start),
        "diverges_at": f"submitted char {common}",
        **_around(source, start + common, received, common),
    }


def _nearest_nonempty(source_lines: list[str], index: int) -> str | None:
    """The nearest source line (by index) with visible text, as "L<n>: <text>"."""
    for distance in range(0, len(source_lines)):
        for candidate in (index - distance, index + distance):
            if 0 <= candidate < len(source_lines):
                text = strip_markers(source_lines[candidate])
                if text.strip():
                    return f"L{candidate + 1}: {text[:80]}"
    return None


def _describe_line(
    item: dict[str, Any], unit: Any, code: Any, source_lines: list[str]
) -> str | None:
    """Add the unit's own fields to `item`; return its source line when it has one."""
    item["line"] = unit
    number = _unit_number(unit)
    if number is None:
        return None
    index = number - 1
    visible = code in VISIBLE_TEXT_CODES
    if not 0 <= index < len(source_lines):
        if visible:
            item["note"] = f"{unit} is outside the source."
            near = _nearest_nonempty(
                source_lines, max(0, min(index, len(source_lines) - 1))
            )
            if near:
                item["nearest_nonempty"] = near
        return None
    line_text = source_lines[index]
    if visible:
        text = strip_markers(line_text)
        if text.strip():
            item["expected_text"] = text
        else:
            item["note"] = f"{unit} is empty."
            near = _nearest_nonempty(source_lines, index)
            if near:
                item["nearest_nonempty"] = near
    elif code not in _ANCHOR_CODES:
        item["source_line"] = line_text
    return line_text


def _append_unique(item: dict[str, Any], key: str, value: Any) -> None:
    values = item.setdefault(key, [])
    if value not in values:
        values.append(value)


def _retry_suffix(
    can_retry: bool, atomic_structure: bool, decision_lines: bool, structured: bool
) -> str:
    if not can_retry:
        return "The server preserved the safest valid result; do not retry."
    if atomic_structure:
        return (
            "Submit the complete corrected structure markup on every retry; "
            "no structure fragments are retained. Preserve exact contiguous "
            "source text and include complete title and bibliography markers."
        )
    if decision_lines:
        return (
            "Submit the complete set of decision lines again, one per "
            "assigned handle; a rejected attempt accepts nothing new."
        )
    if structured:
        return (
            'Send only {"patch":...} with the corrected blocks (summaries: '
            '[{"section_id":..., fields to replace}], paper: {fields}); the '
            "server merges it into your last submission and revalidates the "
            "whole. A full corrected JSON object is also accepted."
        )
    return "Correct only unresolved fragments; accepted fragments are retained."


def _confirm_hint(code: Any) -> str:
    return (
        "Use confirm=true only if "
        + CONFIRM_WHEN.get(code, "your submission is correct for this paper")
        + ": resubmit it unchanged with "
        "confirm=true and the same claim_token. Otherwise change the markup as described."
    )


def _worker_diagnostics(
    diagnostics: list[dict[str, Any]],
    source_lines: list[str],
    *,
    can_retry: bool,
    atomic_structure: bool = False,
    structured: bool = False,
    decision_lines: bool = False,
) -> list[dict[str, Any]]:
    """One item per unit: the line, what is wrong (check, cause) and one
    instruction text (marker details, fixes, retry rule)."""
    items: dict[Any, dict[str, Any]] = {}
    fixes: dict[Any, list[str]] = {}
    details: dict[Any, list[str]] = {}
    for diagnostic in diagnostics:
        code = diagnostic.get("code")
        received = diagnostic.get("received")
        marker = (
            received
            if isinstance(code, str) and code.startswith("marker_not_allowed_")
            else None
        )
        if code in VISIBLE_TEXT_CODES:
            anchor = _closest_detail(diagnostic)
        elif code in _ANCHOR_CODES:
            anchor = _anchor_detail(diagnostic)
        else:
            anchor = {}
        fix = DIAGNOSTIC_FIXES.get(code, "Correct the submitted markup.")
        hint = _confirm_hint(code) if can_retry and code in CONFIRMABLE_CODES else None
        message = diagnostic.get("message")
        field = diagnostic.get("field")
        for position, unit in enumerate(diagnostic.get("units") or [None]):
            item = items.setdefault(unit, {})
            if position == 0:
                item.update(anchor)
            if code == "citation_dropped" and received:
                item["citation"] = received
            line_text = None
            if unit is not None:
                line_text = _describe_line(item, unit, code, source_lines)
            if isinstance(field, str):
                _append_unique(item, "blocks", field)
            line_details = details.setdefault(unit, [])
            if isinstance(marker, str) and marker:
                _append_unique(item, "offending_markers", marker)
                where = f" at {unit}" if unit is not None else ""
                if line_text is not None and marker in line_text:
                    detail = f"`{marker}`{where} is already in the source; do not repeat it."
                else:
                    detail = f"`{marker}`{where} is not allowed in this stage."
                if detail not in line_details:
                    line_details.append(detail)
            line_fixes = fixes.setdefault(unit, [])
            if isinstance(code, str):
                _append_unique(item, "check", code)
            if isinstance(message, str) and message:
                _append_unique(item, "cause", message)
            if fix not in line_fixes:
                line_fixes.append(fix)
            if hint is not None and hint not in line_fixes:
                line_fixes.append(hint)

    suffix = _retry_suffix(can_retry, atomic_structure, decision_lines, structured)
    for unit, item in items.items():
        item["instruction"] = " ".join([*details[unit], *fixes[unit], suffix])
    return list(items.values())


def _merge_ranges(scope: list[dict[str, int]]) -> list[dict[str, int]]:
    """Sort allowed ranges and merge overlapping or touching ones."""
    merged: list[dict[str, int]] = []
    for item in sorted(scope, key=lambda r: (r["start"], r["end"])):
        if merged and item["start"] <= merged[-1]["end"] + 1:
            merged[-1]["end"] = max(merged[-1]["end"], item["end"])
        else:
            merged.append({"start": item["start"], "end": item["end"]})
    return merged


def _line_runs(units: list[str] | list[int]) -> str:
    """["L3","L4","L5","L9"] -> "3-5,9"."""
    numbers = sorted({u if isinstance(u, int) else int(u[1:]) for u in units})
    runs: list[str] = []
    index = 0
    while index < len(numbers):
        end = index
        while end + 1 < len(numbers) and numbers[end + 1] == numbers[end] + 1:
            end += 1
        runs.append(
            str(numbers[index])
            if end == index
            else f"{numbers[index]}-{numbers[end]}"
        )
        index = end + 1
    return ",".join(runs)


def _short_ids(ids: list[str]) -> tuple[str, dict[str, str]]:
    """Common prefix (cut after an underscore) and full id -> short id."""
    if not ids:
        return "", {}
    prefix = os.path.commonprefix(ids)
    prefix = prefix[: prefix.rfind("_") + 1]
    shorts = {full: full[len(prefix):] for full in ids}
    if len(set(shorts.values())) != len(ids) or "" in shorts.values():
        return "", {full: full for full in ids}
    return prefix, shorts


def _assignment_ids(assignment: dict[str, Any]) -> dict[str, Any]:
    """Task-local short ids for the whole assignment (stable across pages)."""
    if assignment.get("kind") != "citation_contexts":
        return {}
    occ_prefix, occ = _short_ids([o["occurrence_id"] for o in assignment["occurrences"]])
    ref_prefix, ref = _short_ids([r["reference_id"] for r in assignment.get("references", [])])
    return {"occ_prefix": occ_prefix, "occ": occ, "ref_prefix": ref_prefix, "ref": ref}


def _view_sections(assignment: dict[str, Any]) -> dict[str, Any]:
    rows = [
        [
            section["section_id"],
            section.get("heading") or "",
            section.get("role") or "",
            _line_runs(section.get("source_units") or []),
        ]
        for section in assignment["sections"]
    ]
    return {
        "kind": assignment["kind"],
        "secs": {"cols": ["section_id", "heading", "role", "lines"], "rows": rows},
    }


def _view_contexts(assignment: dict[str, Any], ids: dict[str, Any]) -> dict[str, Any]:
    """Compact worker view of a citation_contexts assignment: an occurrence table (short ids, line
    runs, cited text, resolved and unresolved refs, context indexes), a deduplicated context table
    and a reference table; empty optional columns are dropped."""
    references = {r["reference_id"]: r for r in assignment.get("references", [])}
    handle_of = {rid: r.get("handle") for rid, r in references.items()}
    ctx_rows: list[list[str]] = []
    ctx_index: dict[tuple[str, str], int] = {}

    def ctx(block: Any) -> int | None:
        if not isinstance(block, dict) or not block.get("text"):
            return None
        key = (_line_runs(block.get("source_units") or []), block["text"])
        if key not in ctx_index:
            ctx_index[key] = len(ctx_rows)
            ctx_rows.append(list(key))
        return ctx_index[key]

    rows = []
    unresolved_any = reason_any = False
    for occurrence in assignment["occurrences"]:
        context = occurrence.get("context") or {}
        resolved = occurrence.get("reference_ids") or []
        resolved_handles = {handle_of.get(r) for r in resolved}
        unresolved = [
            h for h in occurrence.get("handles") or [] if h not in resolved_handles
        ]
        status = occurrence.get("status") or "resolved"
        reason = status.removeprefix("unresolved").lstrip("_")
        unresolved_any = unresolved_any or bool(unresolved)
        reason_any = reason_any or bool(reason)
        rows.append(
            [
                ids["occ"].get(occurrence["occurrence_id"], occurrence["occurrence_id"]),
                _line_runs(occurrence.get("source_units") or []),
                occurrence.get("visible_text") or "",
                ",".join(ids["ref"].get(r, r) for r in resolved),
                " ".join(unresolved),
                reason,
                ctx(context.get("current")),
                ctx(context.get("before")),
                ctx(context.get("after")),
            ]
        )
    columns = ["id", "line", "cited", "refs", "unres", "why", "cur", "bef", "aft"]
    keep = [
        i
        for i, name in enumerate(columns)
        if not (name == "unres" and not unresolved_any)
        and not (name == "why" and not reason_any)
    ]
    view: dict[str, Any] = {
        "kind": "citation_contexts",
        "occ_prefix": ids["occ_prefix"],
        "occ": {
            "cols": [columns[i] for i in keep],
            "rows": [[row[i] for i in keep] for row in rows],
        },
        "ctx": {"cols": ["lines", "text"], "rows": ctx_rows},
    }
    if references:
        view["ref_prefix"] = ids["ref_prefix"]
        view["refs"] = {
            "cols": ["n", "handle", "printed"],
            "rows": [
                [
                    ids["ref"].get(rid, rid),
                    r.get("handle") or "",
                    (r.get("printed_text") or "")[:200],
                ]
                for rid, r in references.items()
            ],
        }
    return view


def _view_assignment(
    assignment: dict[str, Any], version: int, ids: dict[str, Any]
) -> dict[str, Any]:
    """Wire form of an assignment (v1: unchanged internal shape)."""
    if version < 2:
        return assignment
    if assignment["kind"] != "citation_contexts":
        return _view_sections(assignment)
    return _view_contexts(assignment, ids)


def _expand_occurrence_ids(content: str, occurrences: list[dict[str, Any]]) -> str:
    """Map short / prefixed ids in a submitted contexts object to full ids."""
    try:
        payload = json.loads(content)
    except (TypeError, ValueError):
        return content
    if not isinstance(payload, dict) or not isinstance(payload.get("contexts"), list):
        return content
    fulls = [o["occurrence_id"] for o in occurrences]
    prefix, shorts = _short_ids(fulls)
    by_short = {short: full for full, short in shorts.items()}
    changed = False
    for item in payload["contexts"]:
        if not isinstance(item, dict):
            continue
        value = item.get("occurrence_id")
        if isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        if not isinstance(value, str) or value in shorts:
            continue
        key = value.strip()
        for candidate in (key, key.removeprefix("occ_"), key.removeprefix(prefix)):
            if candidate in by_short:
                item["occurrence_id"] = by_short[candidate]
                changed = True
                break
    return _compact(payload) if changed else content
