"""Structured validation diagnostics shared by the worker-submission validators.

`Diagnostic` is one machine-readable finding (code, message and optional units, handle,
expected, received, source_text, hint, field); `as_dict` drops empty fields.  `reject` raises
`ProposalValidationError` carrying one or more diagnostics (a hard failure).
`CONFIRMABLE_CODES` lists the content judgments a worker may stand by with confirm=true;
every other code stays a hard check.  `Concerns` collects confirmable findings during one
validation: waived codes become warnings, the rest are raised together by `settle`.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class Diagnostic:
    """One validation finding: a code, a message and optional locators (units, handle, expected/received)."""

    code: str
    message: str
    units: tuple[str, ...] = ()
    handle: str | None = None
    expected: str | None = None
    received: str | None = None
    source_text: str | None = None
    hint: str | None = None
    field: str | None = None

    def as_dict(self) -> dict[str, Any]:
        """The diagnostic as a plain dict, leaving out unset and empty fields."""
        values = asdict(self)
        values["units"] = list(self.units)
        return {key: value for key, value in values.items() if value not in (None, (), [])}


class ProposalValidationError(ValueError):
    """A submission failed validation; `diagnostics` holds the Diagnostic items (at least one)."""

    def __init__(self, *diagnostics: Diagnostic):
        if not diagnostics:
            raise ValueError("at least one diagnostic is required")
        self.diagnostics = diagnostics
        super().__init__(diagnostics[0].message)


def reject(code: str, message: str, **details: Any) -> None:
    raise ProposalValidationError(Diagnostic(code, message, **details))


# Content judgments a worker may confirm instead of changing its submission.
# Everything else (markup syntax, source preservation, scope, JSON shape,
# evidence grounding) stays a hard check.
CONFIRMABLE_CODES = frozenset(
    {
        "invalid_title_count",
        "invalid_year_count",
        "invalid_year",
        "missing_bibliography_boundary",
        "empty_bibliography_region",
        "incomplete_bibliography_entry",
        "ambiguous_same_line_bibliography_entries",
        "unmarked_bibliography_text",
        "citation_dropped",
        "citation_context_coverage_mismatch",
        "summary_section_coverage_mismatch",
        "missing_paper_summary",
        "missing_front_matter_authors",
    }
)


class Concerns:
    """Collect confirmable content concerns during one validation.

    Waived codes become warnings; every other concern is raised together by
    ``settle`` so one retry can confirm or fix all of them.
    """

    def __init__(self, waived: frozenset[str] = frozenset()) -> None:
        self.waived = waived
        self.pending: list[Diagnostic] = []
        self.warnings: list[dict[str, Any]] = []

    def flag(self, code: str, message: str, **details: Any) -> None:
        """Record a concern: a warning marked confirmed if its code is waived, otherwise pending."""
        diagnostic = Diagnostic(code, message, **details)
        if code in self.waived:
            self.warnings.append({**diagnostic.as_dict(), "confirmed": True})
        else:
            self.pending.append(diagnostic)

    def settle(self) -> list[dict[str, Any]]:
        """Raise ProposalValidationError with all pending concerns, or return the waived warnings."""
        if self.pending:
            raise ProposalValidationError(*self.pending)
        return self.warnings
