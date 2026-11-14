"""Synthetic lit-shaped legacy DB for identity_review, migrated into a corpus.

``build_corpus(tmp_path)`` writes ``lit.duckdb`` (legacy shape), runs
``migration.migrate_legacy`` and ``backfill_reference_links(apply=True)`` and
returns the corpus path. ``EXPECTED`` maps each case to its pair and the
expected band / queue / flags.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from paperclaw_mcp.migration import backfill_reference_links, migrate_legacy

PAPER_COLS = (
    "paper_id VARCHAR, type VARCHAR, title VARCHAR, authors VARCHAR, year INTEGER, journal VARCHAR, "
    "doi VARCHAR, abstract VARCHAR, s2_id VARCHAR, arxiv_id VARCHAR, pubmed_id VARCHAR, pmc_id VARCHAR, "
    "raw_text VARCHAR, extraction_meta VARCHAR"
)

BIELY_ABSTRACT = "We study the prisoner's dilemma on networks whose topology co-evolves with the strategies of rational agents."

# (paper_id, type, title, authors, year, doi, abstract, arxiv, raw_text)
LIVE = [
    ("feynman_1964_magnetic", "owned", "The Feynman Lectures on Physics: Magnetism and Matter", "Feynman, Richard P.", 1964, "10.1000/shared", None, None, None),
    ("li_2016_graph", "owned", "Graph neural networks for traffic flow", "Li, Wei; Zhang, Min", 2016, None, None, None, None),
    ("chain_c", "owned", "Optimal transport methods in economics", "Galichon, Alfred", 2016, None, None, None, None),
    ("96", "external_owned", "Prisoner's Dilemma on Dynamic Networks under Perfect Rationality", "Biely, Christoph; Hanel, Rudolf; Thurner, Stefan", 2007, None, BIELY_ABSTRACT, None, None),
    ("borusyak_2024_revisiting", "owned", "Revisiting event study designs: robust and efficient estimation", "Borusyak, Kirill; Jaravel, Xavier; Spiess, Jann", 2024, None, None, None, None),
    ("rubin_2008_objective", "owned", "For objective causal inference, design trumps analysis", "Rubin, Donald B.", 2008, "10.1214/08-AOAS187", None, None, None),
    ("benjamini_1995_controlling", "owned", "Controlling the false discovery rate: a practical and powerful approach to multiple testing", "Benjamini, Yoav; Hochberg, Yosef", 1995, None, None, None, None),
    ("diem_2020_quantifying", "owned", "Quantifying firm-level economic systemic risk from nation-wide supply networks", "Diem, Christian; Borsos, Andras; Thurner, Stefan", 2020, None, None, None, None),
    ("diem_2020_quantifying_stub", "stub", "Quantifying firm-level economic systemic risk from nation-wide supply networks", "Diem, Christian; Borsos, Andras", 2020, None, None, None, None),
    ("feller_1971_introduction", "owned", "An Introduction to Probability Theory and Its Applications, Vol. II", "Feller, William", 1971, None, None, None, None),
    ("intro_b", "owned", "Introduction", "Smith, John", 2010, None, None, None, None),
    ("bolton_2023_global", "owned", "Global supply chains and the energy transition", "Bolton, Patrick; Kacperczyk, Marcin", 2023, None, None, None, None),
    ("citer_x", "owned", "A paper that cites things", "Citer, A.", 2021, None, None, None, None),
    # P2 minimal pairs (see EXPECTED): HU/EN translation, author order, empty titles, annual report.
    ("kovacs_2015_hungarian", "owned", "Hungarian economic development: a historical overview", "Kovacs, Janos", 2015, "10.1000/hu-en", None, None, None),
    ("lee_2019_trade", "owned", "Trade and growth in small open economies", "Park, Ji-woo; Lee, Anna", 2019, None, None, None, None),
    ("lagi_2011_food", "owned", "The food crises: a quantitative model of food prices", "Lagi, Marco; Bertrini, Karla", 2011, "10.2139/ssrn.1932247", None, None, None),
    ("untitled_2014", "owned", "", "Mendez, Rosa", 2014, None, None, None, None),
    ("ortiz_2023_report", "owned", "Annual report 2023 on climate risk disclosure", "Ortiz, Luis", 2023, None, None, None, None),
    # step 9a: a DOI shared with an archive row and no P0c owner (ambiguous: stays put, flagged)
    ("tanaka_2012_bonds", "owned", "Sovereign bond yields and fiscal expectations in emerging markets", "Tanaka, Hiro", 2012, "10.1000/ambiguous", None, None, None),
    # step 9a: route-B pair that a reviewer calls different (two books with similar titles)
    ("rb_2018_protein", "owned", "Optimal pricing of financial derivatives under uncertainty", "Chen, Lu", 2018, None, None, None, None),
    ("rb_2019_protein", "owned", "Optimal pricing of financial derivatives under uncertainty", "Chen, Lu", 2020, None, None, None, None),
]
# archive rows: (paper_id, title, authors, year, doi, abstract, arxiv, raw_text, canonical_id)
ARCHIVE = [
    ("hanel_2005_phase", "Phase transitions in random networks with competing interactions", "Hanel, Rudolf; Thurner, Stefan", 2005, "10.1000/shared", None, None, None, "feynman_1964_magnetic"),
    ("li_2022_deep", "Monsoon rainfall nowcasting with deep learning", "Li, Wei", 2022, None, None, None, None, "li_2016_graph"),
    ("chain_a", "Optimal transport methods in economics", "Galichon, Alfred", 2016, None, None, None, None, "chain_c"),
    ("chain_b", "Kinked demand curves", "Chiappori, Pierre-Andre", 2017, None, None, None, None, "chain_c"),
    ("biely_2007_prisoner", "Prisoner's dilemma on co-evolving networks under perfect rationality", "Biely, Christoph; Hanel, Rudolf; Thurner, Stefan", 2007, None, BIELY_ABSTRACT, None, None, "96"),
    ("borusyak_2017_revisiting", "Revisiting Event Study Designs: Robust and Efficient Estimation", "Borusyak, Kirill; Jaravel, Xavier; Spiess, Jann", 2017, None, None, None, None, "borusyak_2024_revisiting"),
    ("rubin_2008_objective_2", "For Objective Causal Inference, Design Trumps Analysis", "Rubin, Donald B.", 2008, "10.1214/08-aoas187", None, None, None, "rubin_2008_objective"),
    ("kurz_2008_urban", "Urban park biodiversity", "Kurz, Thomas", 2008, None, "Parks matter.", None, "Biodiversity of urban parks\nIntroduction\nUrban parks host many species.", "benjamini_1995_controlling"),
    ("feller_1968_introduction", "An Introduction to Probability Theory and Its Applications, Vol. I", "Feller, William", 1968, None, None, None, None, "feller_1971_introduction"),
    ("intro_a", "Introduction", "Smith, John", 2010, None, None, None, None, "intro_b"),
    ("bolton_2023_global_2", "Global Supply Chains and the Energy Transition", "Bolton, Patrick; Kacperczyk, Marcin", 2023, None, None, None, None, "bolton_2023_global"),
    ("kovacs_2015_magyar", "A magyar gazdasagi fejlodes tortenete", "Kovacs, Janos", 2015, "10.1000/hu-hu", None, None, None, "kovacs_2015_hungarian"),
    ("lee_2019_trade_a", "Trade and growth in small open economies", "Lee, Anna; Park, Ji-woo", 2019, None, None, None, None, "lee_2019_trade"),
    ("24", "The food crises: a quantitative model of food prices", "Lagi, Marco; Bertrini, Karla", 2011, "10.2139/ssrn.1932247", None, None, None, "lagi_2011_food"),
    ("untitled_2014_arch", "", "Mendez, Rosa", 2014, None, None, None, None, "untitled_2014"),
    ("ortiz_2024_report", "Annual report 2024 on climate risk disclosure", "Ortiz, Maria", 2024, None, None, None, None, "ortiz_2023_report"),
    ("sato_2012_equity", "Equity premium puzzles under habit formation", "Sato, Mina", 2012, "10.1000/ambiguous", None, None, None, "tanaka_2012_bonds"),
]
CHANGES = [
    "archive alias chain_a -> chain_b",
    "archive alias chain_b -> chain_c",
]


def _citations() -> list[tuple]:
    rows: list[tuple] = []
    # li-like: shared outgoing references (citation overlap evidence only).
    for cited in ("x1", "x2", "x3", "x4"):
        rows.append(("li_2016_graph", cited, None))
        rows.append(("li_2022_deep", cited, None))
    # kurz: 3 citers whose cited_title names the archived paper, now pointing at the canonical.
    for n in range(3):
        rows.append((f"citer_k{n}", "benjamini_1995_controlling", "Urban park biodiversity"))
    rows.append(("citer_x", "benjamini_1995_controlling", "Controlling the false discovery rate"))
    rows.append(("citer_y", "benjamini_1995_controlling", "Statistical methods for experimental design"))  # names neither: ambiguous
    # bolton: > 25 citation edges -> HIGH_IMPACT even though auto-same.
    for n in range(30):
        rows.append((f"citer_b{n}", "bolton_2023_global", "Global supply chains and the energy transition"))
    return rows


EXPECTED = {
    # case: (pair_id, band, queue, required flags)
    "doi_collision": ("arch:hanel_2005_phase|live:feynman_1964_magnetic", "REVIEW", "llm", {"C_DOI_SUSPECT", "C_TITLE", "C_AUTHOR"}),
    "cite_overlap_false_merge": ("arch:li_2022_deep|live:li_2016_graph", "AUTO_DIFFERENT", "auto", {"C_TITLE", "C_YEAR"}),
    "chain_flat_true": ("arch:chain_a|live:chain_c", "AUTO_SAME", "auto", set()),
    "chain_hop_wrong_ab": ("arch:chain_a|arch:chain_b", "AUTO_DIFFERENT", "auto", {"C_TITLE", "C_AUTHOR"}),
    "chain_hop_wrong_bc": ("arch:chain_b|live:chain_c", "AUTO_DIFFERENT", "auto", {"C_TITLE", "C_AUTHOR"}),
    # P2: numeric id alone no longer flags C_JUNK, so this is a plain REVIEW (was human/C_JUNK).
    "junk_canonical": ("arch:biely_2007_prisoner|live:96", "REVIEW", "llm", set()),
    "true_version": ("arch:borusyak_2017_revisiting|live:borusyak_2024_revisiting", "REVIEW", "llm", set()),
    "exact_duplicate": ("arch:rubin_2008_objective_2|live:rubin_2008_objective", "AUTO_SAME", "auto", set()),
    "wrong_alias_with_data": ("arch:kurz_2008_urban|live:benjamini_1995_controlling", "AUTO_DIFFERENT", "human", {"C_TITLE", "C_AUTHOR"}),
    "live_duplicate": ("pub:legacy_pub_diem_2020_quantifying|pub:legacy_pub_diem_2020_quantifying_stub", "AUTO_SAME", "auto", set()),
    "volume_differs": ("arch:feller_1968_introduction|live:feller_1971_introduction", "REVIEW", "llm", {"C_VOLUME"}),
    "generic_title": ("arch:intro_a|live:intro_b", "REVIEW", "llm", {"GENERIC"}),
    # P2 (f): high impact (>25 edges) AUTO_SAME goes to the auto queue (was human).
    "high_impact_same": ("arch:bolton_2023_global_2|live:bolton_2023_global", "AUTO_SAME", "auto", set()),
    # P2 minimal pairs
    "translation_hu_en": ("arch:kovacs_2015_magyar|live:kovacs_2015_hungarian", "REVIEW", "llm", {"C_TITLE", "C_DOI"}),  # (a) same author and year: guard
    "author_order": ("arch:lee_2019_trade_a|live:lee_2019_trade", "AUTO_SAME", "auto", set()),  # (b) co-author overlap, same title
    "numeric_archive_id": ("arch:24|live:lagi_2011_food", "AUTO_SAME", "auto", set()),  # (c) id "24", same title and DOI
    "both_titles_empty": ("arch:untitled_2014_arch|live:untitled_2014", "REVIEW", "llm", {"C_JUNK"}),  # (d) never AUTO_DIFFERENT
    "annual_report_family_year": ("arch:ortiz_2024_report|live:ortiz_2023_report", "REVIEW", "llm", set()),  # (e) family name, gap 1
}


def build_legacy(path: Path) -> Path:
    con = duckdb.connect(str(path))
    try:
        con.execute(f"CREATE TABLE papers({PAPER_COLS})")
        con.execute(f"CREATE TABLE papers_archive({PAPER_COLS}, canonical_id VARCHAR, merged_at TIMESTAMP, merged_by VARCHAR)")
        for pid, kind, title, authors, year, doi, abstract, arxiv, raw in LIVE:
            con.execute("INSERT INTO papers VALUES (?,?,?,?,?,NULL,?,?,NULL,?,NULL,NULL,?,NULL)", [pid, kind, title, authors, year, doi, abstract, arxiv, raw])
        for pid, title, authors, year, doi, abstract, arxiv, raw, canonical in ARCHIVE:
            con.execute("INSERT INTO papers_archive VALUES (?,'owned',?,?,?,NULL,?,?,NULL,?,NULL,NULL,?,NULL,?,current_timestamp,'consolidate_legacy')", [pid, title, authors, year, doi, abstract, arxiv, raw, canonical])
        con.execute("CREATE TABLE citations(citing_id VARCHAR, cited_id VARCHAR, marker_num INTEGER, source VARCHAR, cited_title VARCHAR, section VARCHAR, purpose VARCHAR, quote VARCHAR, explanation VARCHAR)")
        con.executemany("INSERT INTO citations VALUES (?,?,NULL,'lit',?,NULL,NULL,NULL,NULL)", _citations())
        con.execute("CREATE TABLE sections(uid VARCHAR, paper_id VARCHAR, section_index INTEGER, heading VARCHAR, summary VARCHAR, annotated_text VARCHAR)")
        con.execute("INSERT INTO sections VALUES ('k1','kurz_2008_urban',0,'Introduction','s','t'), ('k2','kurz_2008_urban',1,'Methods','s','t')")
        for table in ("claims", "keywords", "topics", "methodology", "questions"):
            con.execute(f"CREATE TABLE {table}(paper_id VARCHAR, text VARCHAR)")
        con.execute("CREATE TABLE _changes(id INTEGER, description VARCHAR, paper_id VARCHAR)")
        con.executemany("INSERT INTO _changes VALUES (?,?,NULL)", [[n, d] for n, d in enumerate(CHANGES, 1)])
    finally:
        con.close()
    return path


def build_corpus(directory: Path) -> Path:
    source = build_legacy(directory / "lit.duckdb")
    target = directory / "corpus.duckdb"
    migrate_legacy(source_db=source, target_db=target, dry_run=False)
    backfill_reference_links(target, apply=True)
    return target
