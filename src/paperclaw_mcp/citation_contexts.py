"""Citation-context stage: purpose, stance and claim judgments per occurrence."""
from __future__ import annotations

from typing import Any

from .diagnostics import Concerns, Diagnostic, ProposalValidationError, reject
from .stage import document_header, parse_json_object

PURPOSES = (
    "background", "method", "data", "tool_software", "result_comparison",
    "support", "contrast_critique", "extension", "definition", "other",
)
STANCES = ("supporting", "neutral", "contrasting")
CONFIDENCES = ("high", "medium", "low")
MAX_CLAIM_CHARS = 300
_REQUIRED_KEYS = {"occurrence_id", "purpose", "stance", "claim", "confidence"}


def _judgment_record(
    submitted: dict[str, Any],
    occurrence: dict[str, Any],
) -> tuple[dict[str, Any], bool]:
    """Validate one submitted judgment record and merge it into its occurrence.

    Returns (completed record, uncertain) where uncertain is true for low confidence or a note."""
    occurrence_id = occurrence["occurrence_id"]
    keys = set(submitted)
    if not _REQUIRED_KEYS <= keys or not keys <= _REQUIRED_KEYS | {"uncertainty"}:
        reject(
            "invalid_context_record",
            "Each record must contain occurrence_id, purpose, stance, claim, "
            "confidence and optionally uncertainty.",
            units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} record",
            received=" ".join(sorted(keys)),
        )
    failures: list[Diagnostic] = []
    for name, allowed in (
        ("purpose", PURPOSES),
        ("stance", STANCES),
        ("confidence", CONFIDENCES),
    ):
        if submitted[name] not in allowed:
            failures.append(
                Diagnostic(
                    f"invalid_context_{name}",
                    f"{name} must be one of: {', '.join(allowed)}.",
                    units=tuple(occurrence["source_units"]),
                    field=f"{occurrence_id} {name}",
                    received=str(submitted[name]),
                )
            )
    claim = submitted["claim"]
    if not isinstance(claim, str) or not claim.strip():
        failures.append(
            Diagnostic(
                "invalid_context_claim",
                "claim must be a non-empty string.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} claim",
            )
        )
    elif len(claim.strip()) > MAX_CLAIM_CHARS:
        failures.append(
            Diagnostic(
                "context_claim_too_long",
                f"claim must be one short sentence of at most {MAX_CLAIM_CHARS} characters.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} claim",
                received=str(len(claim.strip())),
            )
        )
    uncertainty = submitted.get("uncertainty")
    if uncertainty is not None and (
        not isinstance(uncertainty, str) or not uncertainty.strip()
    ):
        failures.append(
            Diagnostic(
                "invalid_context_uncertainty",
                "uncertainty must be a non-empty string or omitted/null.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} uncertainty",
            )
        )
    if failures:
        raise ProposalValidationError(*failures)
    note = uncertainty.strip() if isinstance(uncertainty, str) else None
    return (
        {
            **occurrence,
            "purpose": submitted["purpose"],
            "stance": submitted["stance"],
            "claim": claim.strip(),
            "confidence": submitted["confidence"],
            "uncertainty": note,
        },
        submitted["confidence"] == "low" or note is not None,
    )


def accept_citation_contexts(
    addressed_citations: str,
    assigned_occurrences: list[dict[str, Any]],
    allowed_ranges: list[dict[str, int]],
    content: str,
    revision_id: str,
    *,
    waived: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], dict[str, int]]:
    """Validate one shard of purpose/stance/claim judgments.

    The text contexts are server-cut (``cut_context``) and already part of each
    assigned occurrence; the worker returns only judgments about them.
    """
    concerns = Concerns(waived)
    payload = parse_json_object(content, "citation context")
    if set(payload) != {"contexts"} or not isinstance(payload["contexts"], list):
        reject(
            "invalid_context_payload",
            "Return exactly one contexts array in the JSON object.",
        )

    expected_by_id = {
        occurrence["occurrence_id"]: occurrence for occurrence in assigned_occurrences
    }
    received_ids = [
        item.get("occurrence_id") if isinstance(item, dict) else None
        for item in payload["contexts"]
    ]
    if (
        any(not isinstance(item, str) for item in received_ids)
        or len(received_ids) != len(set(received_ids))
        or set(received_ids) != set(expected_by_id)
    ):
        concerns.flag(
            "citation_context_coverage_mismatch",
            "Return exactly one context for every assigned occurrence_id and no others.",
            expected=" ".join(expected_by_id),
            received=" ".join(str(item) for item in received_ids),
        )

    records: list[dict[str, Any]] = []
    uncertain = 0
    failures: list[Diagnostic] = []
    seen: set[str] = set()
    for submitted in payload["contexts"]:
        # Unassigned or repeated records only survive a confirmed coverage
        # concern; they are dropped rather than stored.
        occurrence_id = (
            submitted.get("occurrence_id") if isinstance(submitted, dict) else None
        )
        if occurrence_id not in expected_by_id or occurrence_id in seen:
            continue
        seen.add(occurrence_id)
        try:
            record, is_uncertain = _judgment_record(
                submitted, expected_by_id[occurrence_id]
            )
        except ProposalValidationError as exc:
            # Report every failing record at once so one retry can fix them all.
            failures.extend(exc.diagnostics)
            continue
        uncertain += is_uncertain
        records.append(record)
    if failures:
        raise ProposalValidationError(*failures)

    result = {
        "document": document_header(
            revision_id,
            "citation_contexts",
            "complete_with_uncertainty" if uncertain else "complete",
        ),
        "contexts": records,
        "warnings": concerns.settle(),
    }
    return result, {"citation_contexts": len(records), "uncertain_contexts": uncertain}
