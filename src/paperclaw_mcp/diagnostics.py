from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class Diagnostic:
    code: str
    message: str
    units: tuple[str, ...] = ()
    handle: str | None = None
    expected: str | None = None
    received: str | None = None
    source_text: str | None = None
    hint: str | None = None

    def as_dict(self) -> dict[str, Any]:
        values = asdict(self)
        values["units"] = list(self.units)
        return {key: value for key, value in values.items() if value not in (None, (), [])}


class ProposalValidationError(ValueError):
    def __init__(self, *diagnostics: Diagnostic):
        if not diagnostics:
            raise ValueError("at least one diagnostic is required")
        self.diagnostics = diagnostics
        super().__init__(diagnostics[0].message)


def reject(code: str, message: str, **details: Any) -> None:
    raise ProposalValidationError(Diagnostic(code, message, **details))
