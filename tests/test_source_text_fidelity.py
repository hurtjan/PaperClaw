"""Source text with entities, bare angle brackets and U+00A0 must be citable.

Live regression: Docling emitted "Meo, &amp; Ozkan". Models cannot emit
U+00A0, so every spelling of the line was rejected. Ingestion now stores clean
text in normalized.txt (IngestService._normalize): Docling entities are decoded
and NBSP-like spaces become plain spaces. The validators still match exactly up
to whitespace and never unescape; the LINES below keep the entity text on purpose.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.patch import addressed_view, canonical_substring
from paperclaw_mcp.service import ExtractedPdf, IngestService
from paperclaw_mcp.structure import accept_structure
from paperclaw_mcp.summaries import _evidence_block

LINES = [
    "Title line",
    "Adebayo, Meo, &amp; Ozkan (2024) and Smith &amp; Jones; A & B; x < y > z.",
]


@pytest.mark.parametrize(
    "quote",
    [
        "Meo, &amp; Ozkan",  # NBSP typed as a plain space
        "Meo, &amp; Ozkan",  # exact
        "Smith &amp; Jones",
        "A & B",
        "x < y > z.",
    ],
)
def test_quotes_accepted_and_stored_canonically(quote: str) -> None:
    source = LINES[1]
    evidence = _evidence_block(
        {"source_units": ["L2"], "quote": quote},
        visible_lines=LINES,
        allowed_lines={2},
        field="e",
    )
    assert evidence["quote"] in source


def test_validator_does_not_unescape_entities() -> None:
    with pytest.raises(ProposalValidationError):
        _evidence_block(
            {"source_units": ["L2"], "quote": "Smith & Jones"},
            visible_lines=LINES,
            allowed_lines={2},
            field="e",
        )
    assert canonical_substring("a  b", "a b") == "a  b"
    assert canonical_substring("a b a b", "a b") is None


def test_structure_accepts_nbsp_line_typed_with_plain_space() -> None:
    addressed = addressed_view("\n".join(LINES) + "\n")
    content = (
        "@@ [L1] @@\n<pc-title>Title line</pc-title>\n"
        "@@ [L2] @@\n<pc-heading>Adebayo, Meo, &amp; Ozkan (2024)</pc-heading>"
        " and Smith &amp; Jones; A & B; x < y > z."
    )
    accept_structure(
        addressed, content, "rev", waived=frozenset({"missing_bibliography_boundary"})
    )


_PDF_TEXT = "Title\n\nAdebayo, Meo, &amp; Özkan (2024) and Smith &amp; Jones.\n"


def test_pdf_normalization_decodes_entities_and_folds_nbsp() -> None:
    clean = IngestService._normalize(_PDF_TEXT, unescape_entities=True)
    assert clean == "Title\n\nAdebayo, Meo, & Özkan (2024) and Smith & Jones.\n"


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("Meo, &amp; Özkan\n", "Meo, &amp; Özkan\n"),
        (
            "x &lt; y &gt; z &quot;q&quot; &#39;s&#39;\n",
            "x &lt; y &gt; z &quot;q&quot; &#39;s&#39;\n",
        ),
        ("a b c d\n", "a b c d\n"),
        ("a&nbsp;b\n", "a&nbsp;b\n"),
    ],
)
def test_text_sources_keep_entities_literally_but_fold_nbsp(
    raw: str, expected: str
) -> None:
    assert IngestService._normalize(raw) == expected


def test_pdf_numeric_entity_line_break_does_not_add_a_line() -> None:
    raw = "A&#10;B&#13;&#x0A;C&#8232;D\n"
    clean = IngestService._normalize(raw, unescape_entities=True)
    assert clean == "A B  C D\n"
    assert addressed_view(clean) == "[L1] A B  C D\n"


def test_pdf_normalization_leaves_bare_and_unknown_ampersands() -> None:
    raw = "R&D and Q&A; &foo; AT&T &copy 2020\n"
    assert IngestService._normalize(raw, unescape_entities=True) == raw


def _ingest_text(tmp_path: Path, filename: str, body: bytes) -> tuple[Path, Path]:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / filename).write_bytes(body)
    run = service.ingest()
    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id
    return artifacts / "raw.txt", artifacts / "normalized.txt"


def test_pdf_ingest_stores_clean_normalized_and_verbatim_raw(tmp_path: Path) -> None:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=_PDF_TEXT,
        page_count=1,
        extractor="Docling",
        extractor_version="1",
    )
    run = service.ingest()
    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id
    assert (artifacts / "raw.txt").read_text(encoding="utf-8") == _PDF_TEXT
    normalized = (artifacts / "normalized.txt").read_text(encoding="utf-8")
    assert "[L3] Adebayo, Meo, & Özkan (2024) and Smith & Jones.\n" in normalized
    assert "&amp;" not in normalized and " " not in normalized


def test_text_ingest_keeps_entities_and_raw_untouched(tmp_path: Path) -> None:
    body = "Meo, &amp; Özkan (2024)\n".encode("utf-8")
    raw, normalized = _ingest_text(tmp_path, "notes.md", body)
    assert raw.read_text(encoding="utf-8") == "Meo, &amp; Özkan (2024)\n"
    assert normalized.read_text(encoding="utf-8") == "[L1] Meo, &amp; Özkan (2024)\n"
