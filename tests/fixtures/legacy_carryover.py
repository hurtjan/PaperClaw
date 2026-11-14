"""Synthetic legacy source for the 11a carry-over test (tests/test_legacy_carryover.py).

Three live legacy papers, one canonical with a WRONG label, and the markup the carry-over cleans.
Feed ``LABELS`` as the ``labels`` argument; the real merge_labels.json is never read by tests.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

PAPER_COLS = (
    "paper_id VARCHAR, type VARCHAR, title VARCHAR, authors VARCHAR, year INTEGER, journal VARCHAR, "
    "doi VARCHAR, abstract VARCHAR, s2_id VARCHAR, arxiv_id VARCHAR, pubmed_id VARCHAR, pmc_id VARCHAR, "
    "raw_text VARCHAR, extraction_meta VARCHAR"
)

# (paper_id, title, authors, year, journal, abstract)
PAPERS = [
    ("smith_2020_alpha", "Alpha study", "Smith, John; Doe, Jane", 2020, "Journal of Things", "Alpha abstract text."),
    ("jones_2019_beta", "Beta study", "", 2019, "Beta Journal", None),
    ("wrong_2018_gamma", "Gamma study", "Wrong, Author", 2018, "Gamma Journal", "Gamma abstract."),
]

# (author_id, canonical_name, name_variants, paper_count)
AUTHORS = [
    ("smith_john", "Smith, John", "Smith, John|Smith, J.", 1),
    ("doe_jane", "Doe, Jane", "Doe, Jane", 1),
    ("jones_ann", "Jones, Ann", "Jones, Ann|Jones, A.", 1),
    ("wrong_author", "Wrong, Author", "Wrong, Author", 1),
]
PAPER_AUTHORS = [
    ("smith_2020_alpha", "smith_john"), ("smith_2020_alpha", "doe_jane"),
    ("jones_2019_beta", "jones_ann"), ("wrong_2018_gamma", "wrong_author"),
]

# (citing, cited, marker, source, cited_title, section, purpose, quote, explanation)
CITATIONS = [
    ("smith_2020_alpha", "jones_2019_beta", 1, "lit", "Beta study", "Introduction", "background", "q1 exact", None),
    ("smith_2020_alpha", "jones_2019_beta", 2, "lit", "Beta study", "Methods", "methodology", "q2 synonym", None),
    ("smith_2020_alpha", "jones_2019_beta", 3, "lit", "Beta study", "Results", "comparison", "q3 uncertain", None),
    ("smith_2020_alpha", "jones_2019_beta", 4, "lit", "Beta study", "Results", None, "q4 no label", None),
    ("smith_2020_alpha", "jones_2019_beta", 5, "lit", "Beta study", "Discussion", "motivation", None, "motivation without a quote"),
    ("wrong_2018_gamma", "smith_2020_alpha", 1, "lit", "Alpha study", "Intro", "background", "q5 from excluded", None),
]

# (uid, paper_id, section_index, heading, summary, annotated_text)
SECTIONS = [
    ("a1", "smith_2020_alpha", 0, "Introduction", "Intro summary.",
     "<§0:Introduction>\n\nAlpha is big... [key finding on coverage] ...Its coverage is wide."),
    ("a2", "smith_2020_alpha", 1, "Empty part", "[Empty section]", "placeholder text here"),
    ("a3", "smith_2020_alpha", 2, "Methods", "", "Methods prose."),
    ("b1", "jones_2019_beta", 0, "Body", "Body summary.", "Beta body."),
    ("c1", "wrong_2018_gamma", 0, "Body", "Gamma summary.", "[key result] Gamma result."),
    # Prose-label annotations count (describes data, method step 1); citations, key tag, placeholder, math glyphs,
    # dates and scrape remnants do not. Raw text keeps all of it.
    ("d1", "jones_2019_beta", 1, "Notes", "Notes summary.",
     "Beta notes [describes data] cite [12], [3,4] and [5–7]. [Empty section] [key note] [ i ] [epsilon1] "
     "[13/03/2026] [CrossRef] [FREE Full text] [caveat] [method step 1] end."),
    # Truncation marker from the legacy export: flagged truncated, not counted as an annotation.
    ("d2", "smith_2020_alpha", 3, "Long", "Long summary.",
     "Text before the cut [… section truncated for length …] and more."),
]

# A WRONG canonical (skipped for authors and abstract/venue) and two rows that must not skip anything.
LABELS = [
    {"archive_id": "old_gamma", "canonical_id": "wrong_2018_gamma", "label": "WRONG", "has_data": {}},
    {"archive_id": "old_alpha", "canonical_id": "smith_2020_alpha", "label": "SAME_WORK", "has_data": {}},
    {"archive_id": "old_unknown", "canonical_id": "not_in_corpus", "label": "JUNK", "has_data": {}},
]


# --- 11b extras (build_legacy(path, archive=True)) ---
# Extra live papers: (paper_id, title, raw_text, abstract, journal)
EXTRA_LIVE = [
    ("canon_notext", "Notext canonical", None, None, None),
    ("canon_text", "Text canonical", "canonical own text\nsecond line\n", None, None),
]
EXTRA_SECTIONS = [("ct1", "canon_text", 0, "Body", "CT summary.", "CT body.")]
# (paper_id, title, raw_text, abstract, journal, canonical_id)
ARCHIVE = [
    ("arch_same_nt", "Notext canonical", "archive text one\nline two\n", "Archive abstract one.", "Arch Journal", "canon_notext"),
    ("arch_same_nt2", "Notext canonical", "archive text two is the longest\nline two\nline three\n", "A longer archive abstract for the same paper.", None, "canon_notext"),
    ("arch_same_t", "Text canonical", "alternate archive text", "Abstract for the text canonical.", "Text Journal", "canon_text"),
    ("arch_same_alpha", "Alpha study", None, "Different alpha abstract.", "Other Journal", "smith_2020_alpha"),
    ("arch_diff", "Different paper", "split-off text\nsecond", "Different abstract.", "Diff Journal", "jones_2019_beta"),
    ("arch_unsure", "Unsure paper", "unsure text", "Unsure abstract.", None, "jones_2019_beta"),
    ("arch_conflict", "Conflict paper", "conflict text", None, None, "jones_2019_beta"),
    ("arch_gamma", "Gamma study", None, None, None, "wrong_2018_gamma"),
]
ARCHIVE_SECTIONS = [
    ("x1", "arch_same_t", 0, "Archive body", "X summary.", "Archive [key tag] body."),
    ("x2", "arch_same_alpha", 0, "Alpha archive", "Alpha extra.", "Alpha archive body."),
    ("x3", "arch_same_nt", 0, "Intro", "Nt summary.", "Nt text."),
    ("x4", "arch_same_nt", 1, "Methods", "Nt methods.", "Nt methods text."),
    ("d1x", "arch_diff", 0, "Diff intro", "Diff summary.", "Diff intro text."),
    ("d2x", "arch_diff", 1, "Diff end", "", "Diff end text."),
    ("u1", "arch_unsure", 0, "Unsure", "Unsure summary.", "Unsure text."),
]
# (table, paper_id, text)
ARCHIVE_ANALYSIS = [
    ("claims", "arch_diff", "Diff claim one"), ("claims", "arch_diff", "Diff claim two"), ("topics", "arch_diff", "Topic X"),
    ("claims", "arch_same_alpha", "ALPHA   claim"), ("claims", "arch_same_alpha", "Brand new alpha claim"),
    ("keywords", "arch_same_nt", "kw one"), ("keywords", "arch_unsure", "kw unsure"),
]
LIVE_ANALYSIS = [("claims", "smith_2020_alpha", "alpha claim")]
# identity_reviews rows: (a, b, decision, new_pub)
REVIEWS = [
    ("arch_same_nt", "live:canon_notext", "same", None),
    ("arch_same_nt2", "live:canon_notext", "same", None),
    ("arch_same_t", "live:canon_text", "same", None),
    ("arch_same_alpha", "live:smith_2020_alpha", "same", None),
    ("arch_diff", "live:jones_2019_beta", "different", "legacy_pub_arch_diff"),
    ("arch_unsure", "live:jones_2019_beta", "unsure", None),
    ("arch_conflict", "live:jones_2019_beta", "same", None),
    ("arch_conflict", "live:smith_2020_alpha", "different", "legacy_pub_arch_conflict"),
    ("arch_gamma", "live:wrong_2018_gamma", "different", "legacy_pub_arch_gamma"),
]


# Real replica column lists (text column first after paper_id; the rest NULL in the fixture).
ANALYSIS_COLS = {
    "claims": "paper_id VARCHAR, claim VARCHAR, type VARCHAR, confidence VARCHAR, evidence_basis VARCHAR, quantification VARCHAR, supporting_citations VARCHAR, uid VARCHAR",
    "methodology": "paper_id VARCHAR, type VARCHAR, model_name VARCHAR, approach VARCHAR, temporal_scope VARCHAR, geographic_scope VARCHAR, unit_of_analysis VARCHAR, scenarios VARCHAR",
    "topics": "paper_id VARCHAR, field VARCHAR, value VARCHAR, uid VARCHAR",
    "keywords": "paper_id VARCHAR, keyword VARCHAR, uid VARCHAR",
    "questions": "paper_id VARCHAR, question VARCHAR",
}


def build_legacy(path: Path, archive: bool = False) -> Path:
    con = duckdb.connect(str(path))
    try:
        con.execute(f"CREATE TABLE papers({PAPER_COLS})")
        for paper_id, title, authors, year, journal, abstract in PAPERS:
            con.execute(
                "INSERT INTO papers VALUES (?, 'owned', ?, ?, ?, ?, NULL, ?, NULL, NULL, NULL, NULL, NULL, NULL)",
                [paper_id, title, authors, year, journal, abstract],
            )
        con.execute(
            "CREATE TABLE citations(citing_id VARCHAR, cited_id VARCHAR, marker_num INTEGER, source VARCHAR, "
            "cited_title VARCHAR, section VARCHAR, purpose VARCHAR, quote VARCHAR, explanation VARCHAR)"
        )
        con.executemany("INSERT INTO citations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", CITATIONS)
        con.execute("CREATE TABLE sections(uid VARCHAR, paper_id VARCHAR, section_index INTEGER, heading VARCHAR, summary VARCHAR, annotated_text VARCHAR)")
        con.executemany("INSERT INTO sections VALUES (?, ?, ?, ?, ?, ?)", SECTIONS)
        con.execute("CREATE TABLE authors(author_id VARCHAR, canonical_name VARCHAR, type VARCHAR, name_variants VARCHAR, paper_count INTEGER, owned_paper_count INTEGER)")
        con.executemany("INSERT INTO authors VALUES (?, ?, 'person', ?, ?, ?)", [(a, c, v, n, n) for a, c, v, n in AUTHORS])
        con.execute("CREATE TABLE paper_authors(paper_id VARCHAR, author_id VARCHAR)")
        con.executemany("INSERT INTO paper_authors VALUES (?, ?)", PAPER_AUTHORS)
        for table in ("claims", "keywords", "topics", "methodology", "questions"):
            con.execute(f"CREATE TABLE {table}({ANALYSIS_COLS[table]})")
        if archive:
            for paper_id, title, raw_text, abstract, journal in EXTRA_LIVE:
                con.execute("INSERT INTO papers VALUES (?, 'owned', ?, '', 2021, ?, NULL, ?, NULL, NULL, NULL, NULL, ?, NULL)",
                            [paper_id, title, journal, abstract, raw_text])
            con.executemany("INSERT INTO sections VALUES (?, ?, ?, ?, ?, ?)", EXTRA_SECTIONS)
            con.execute("CREATE TABLE papers_archive(paper_id VARCHAR, title VARCHAR, raw_text VARCHAR, abstract VARCHAR, journal VARCHAR, canonical_id VARCHAR)")
            con.executemany("INSERT INTO papers_archive VALUES (?, ?, ?, ?, ?, ?)", ARCHIVE)
            con.executemany("INSERT INTO sections VALUES (?, ?, ?, ?, ?, ?)", ARCHIVE_SECTIONS)
            con.executemany("INSERT INTO claims(paper_id, claim, uid) VALUES (?, ?, ?)",
                            [(p, t, f"{p}-c{i}") for i, (tb, p, t) in enumerate(ARCHIVE_ANALYSIS + LIVE_ANALYSIS) if tb == "claims"])
            con.executemany("INSERT INTO topics(paper_id, field, value, uid) VALUES (?, 'subject', ?, ?)",
                            [(p, t, f"{p}-t{i}") for i, (tb, p, t) in enumerate(ARCHIVE_ANALYSIS) if tb == "topics"])
            con.executemany("INSERT INTO keywords(paper_id, keyword, uid) VALUES (?, ?, ?)",
                            [(p, t, f"{p}-k{i}") for i, (tb, p, t) in enumerate(ARCHIVE_ANALYSIS) if tb == "keywords"])
    finally:
        con.close()
    return path
