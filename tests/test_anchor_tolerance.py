"""Anchors tolerate ligatures, line-break hyphens and removed spaces; stored text is the source."""

from __future__ import annotations

import pytest

from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.patch import apply_fragments, canonical_substring


def run(source: list[str], body: str, first: int = 1, last: int | None = None) -> list[str]:
    header = f"@@ [L{first}] @@" if last is None else f"@@ [L{first}:L{last}] @@"
    return apply_fragments(f"{header}\n{body}", source, allow_whitespace_variance=True)


def test_ligature_anchor_stores_source_bytes() -> None:
    out = run(["An eﬀect here"], "An <pc-title>effect</pc-title> here")
    assert out == ["An <pc-title>eﬀect</pc-title> here"]


def test_hyphen_join_across_line_break() -> None:
    out = run(["See Re-", "view of it"], "<pc-title>Review</pc-title>", 1, 2)
    assert out == ["See <pc-title>Re-", "view</pc-title> of it"]
    assert "\n".join(strip_markers(line) for line in out) == "See Re-\nview of it"
    out = run(["the Mil-", "lenium"], "the Millenium", 1, 2)
    assert out == ["the Mil-", "lenium"]


def test_removed_space_and_marker_inside() -> None:
    out = run(["see doi. org/10 now"], "see <pc-title>doi.org</pc-title>/10 now")
    assert out == ["see <pc-title>doi. org</pc-title>/10 now"]


def test_added_characters_still_rejected() -> None:
    with pytest.raises(ProposalValidationError):
        run(["year 2013 ok"], "year (2013) ok")


def test_ambiguous_normalized_match_rejected() -> None:
    with pytest.raises(ProposalValidationError):
        run(["a doi. org b doi. org"], "doi.org")


def test_exact_and_whitespace_unchanged() -> None:
    assert run(["a  b c"], "a b c") == ["a  b c"]
    assert run(["a b"], "<pc-title>a b</pc-title>") == ["<pc-title>a b</pc-title>"]


def test_canonical_substring_tolerant() -> None:
    assert canonical_substring("x eﬀect y", "effect") == "eﬀect"
    assert canonical_substring("doi. org", "doi.org") == "doi. org"
    assert canonical_substring("a doi. org b doi.org", "doi.org") == "doi.org"
    assert canonical_substring("year 2013", "(2013)") is None


def _wrapped(out: list[str], tag: str) -> str:
    text = "\n".join(out)
    start = text.index(f"<pc-{tag}>") + len(tag) + 5
    return text[start : text.index(f"</pc-{tag}>")]


@pytest.mark.parametrize(
    "body, wrapped",
    [
        ("a <pc-title>effect</pc-title> b", "eﬀect"),
        ("a e<pc-title>ffect</pc-title> b", "ﬀect"),
        ("a <pc-title>e</pc-title>ffect b", "e"),
        ("a <pc-title>eff</pc-title>ect b", "eﬀ"),
        ("a eff<pc-title>ect</pc-title> b", "ect"),
    ],
)
def test_markers_around_ligature(body: str, wrapped: str) -> None:
    source = "a eﬀect b"
    out = run([source], body)
    assert "".join(strip_markers(x) for x in out) == source
    assert _wrapped(out, "title") == wrapped


def test_markers_around_hyphen_join() -> None:
    source = ["see Re-", "view of it"]
    out = run(source, "see <pc-title>Review</pc-title> of it", 1, 2)
    assert [strip_markers(x) for x in out] == source
    assert _wrapped(out, "title") == "Re-\nview"


def test_hits_must_not_start_or_end_inside_a_ligature() -> None:
    assert canonical_substring("ﬁnance", "i") is None
    assert canonical_substring("ﬁnance", "finance") == "ﬁnance"
    out = run(["the ﬁnance"], "the <pc-title>finance</pc-title>")
    assert out == ["the <pc-title>ﬁnance</pc-title>"]
    assert canonical_substring("an eﬀect", "fect") is None
    assert canonical_substring("an eﬀect", "effect") == "eﬀect"
    with pytest.raises(ProposalValidationError):
        run(["an eﬀect"], "an e<pc-title>fect</pc-title>")
