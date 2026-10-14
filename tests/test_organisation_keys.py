"""Organisation authors keep their full normalised name as key; person keys are unchanged."""
from __future__ import annotations

import pytest

from paperclaw_mcp.front_matter import accept_front_matter
from paperclaw_mcp.identifiers import (
    author_key,
    author_keys,
    clean_authors,
    family_key,
    is_organisation,
    organisation_acronym,
    organisation_key,
    organisation_keys,
    split_author_name,
)
from paperclaw_mcp.patch import addressed_view


@pytest.mark.parametrize(
    ("printed", "key"),
    [
        ("50Hertz", "50hertz"),
        ("350.org", "350org"),
        ("BGR", "bgr"),
        ("D2L", "d2l"),
        ("Center for Climate and Energy Solutions", "centerforclimateandenergysolutions"),
    ],
)
def test_organisation_key_is_the_full_normalised_name(printed: str, key: str) -> None:
    assert is_organisation(printed)
    parts = split_author_name(printed)
    assert parts == {"family": printed, "given": "", "initials": ""}
    assert family_key(parts["family"]) == key
    assert clean_authors([printed]) == [printed]
    assert author_key(clean_authors([printed])) == key


def test_person_key_drops_affiliation_digits_and_keeps_the_last_word() -> None:
    assert not is_organisation("A Smith 1,2")
    assert clean_authors(["A Smith 1,2"]) == ["A Smith"]
    assert split_author_name("A Smith 1,2") == {"family": "Smith", "given": "A", "initials": "A"}
    assert author_key(clean_authors(["A Smith 1,2"])) == "smith"
    assert author_key(clean_authors(["Ruhnau, O.", "Stiewe, C."])) == "ruhnau"
    assert family_key("van der Berg") == "berg"


def test_organisation_marker_with_affiliation_mark_keeps_the_name() -> None:
    assert clean_authors(["50Hertz2"]) == ["50Hertz"]
    assert author_key(clean_authors(["Center for Climate and Energy Solutions*"])) == (
        "centerforclimateandenergysolutions"
    )


def test_front_matter_record_keys_an_organisation_author_whole() -> None:
    lines = [
        "Title",
        "Jan Hurt 1 , 50Hertz 2",
        "1 Complexity Science Hub, Vienna",
        "2 Center for Climate and Energy Solutions",
    ]
    content = (
        '@@ [L2] @@\n<pc-author affils="1">Jan Hurt</pc-author> 1 , '
        '<pc-author affils="2">50Hertz</pc-author> 2\n'
        '@@ [L3] @@\n1 <pc-affil key="1">Complexity Science Hub, Vienna</pc-affil>\n'
        '@@ [L4] @@\n2 <pc-affil key="2">Center for Climate and Energy Solutions</pc-affil>'
    )
    records = accept_front_matter(addressed_view("\n".join(lines) + "\n"), content, "rev_x")[1]
    assert [(a["printed"], a["family"], a["family_key"]) for a in records["authors"]] == [
        ("Jan Hurt", "Hurt", "hurt"),
        ("50Hertz", "50Hertz", "50hertz"),
    ]


LONG_BGR = "Federal Institute for Geosciences and Natural Resources (BGR)"


def test_bracketed_acronym_is_a_second_key_not_part_of_the_full_key() -> None:
    assert organisation_key(LONG_BGR) == "federalinstituteforgeosciencesandnaturalresources"
    assert organisation_acronym(LONG_BGR) == "bgr"
    assert organisation_keys(LONG_BGR) == ["federalinstituteforgeosciencesandnaturalresources", "bgr"]
    assert author_keys(clean_authors([LONG_BGR, "Hurt, J."])) == [
        "federalinstituteforgeosciencesandnaturalresources",
        "bgr",
    ]


@pytest.mark.parametrize(
    ("printed", "keys"),
    [
        ("BGR", ["bgr"]),
        ("50Hertz", ["50hertz"]),
        ("Center for Climate and Energy Solutions", ["centerforclimateandenergysolutions"]),
    ],
)
def test_organisation_without_a_separate_acronym_has_one_key(printed: str, keys: list[str]) -> None:
    assert organisation_keys(printed) == keys
    assert author_keys(clean_authors([printed])) == keys


def test_acronym_is_never_invented_from_initials() -> None:
    assert organisation_acronym("Federal Institute for Geosciences and Natural Resources") is None
    assert organisation_keys("Federal Institute for Geosciences and Natural Resources") == [
        "federalinstituteforgeosciencesandnaturalresources"
    ]


def test_person_first_author_has_one_key_and_no_key_for_an_unreadable_name() -> None:
    assert author_keys(clean_authors(["Ruhnau, O.", "Stiewe, C."])) == ["ruhnau"]
    assert author_keys(clean_authors(["A Smith 1,2"])) == ["smith"]
    assert author_keys([]) == []
    assert author_keys(clean_authors(["Regulation (EC) No 1893/2006"])) == []
