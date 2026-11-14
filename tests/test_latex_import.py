"""LaTeX/arXiv import: bundles through the real pipeline, sidecar identity, stub id matching."""
from __future__ import annotations

import gzip
import io
import json
import tarfile
from hashlib import sha256
from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import latex
from paperclaw_mcp.arxiv import ArxivClient, ArxivService
from paperclaw_mcp.config import Settings
from paperclaw_mcp.corpus import _with_sidecar_identifiers
from paperclaw_mcp.matching import stub_identifier_hits
from paperclaw_mcp.service import IngestService


def _tar(files: dict[str, str], extra=None) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name, text in files.items():
            info = tarfile.TarInfo(name)
            data = text.encode()
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


MAIN = r"""\documentclass{article}
\title{Sparse Widgets}
\author{Ada Author}
\begin{document}
\maketitle
\begin{abstract}We study widgets \citep{smith20}.\end{abstract}
\section{Introduction}
Widgets are known~\cite{smith20,lee19}. See \citet{lee19}. % hidden
\input{sec2}
\bibliographystyle{plain}
\bibliography{refs}
\end{document}
"""
SEC2 = r"\section{Method} We follow \citep[see][p.~3]{lee19}."
BIB = r"""@article{smith20, author={Smith, John and Doe, Jane}, title={Widgets at scale}, journal={J. Widgets}, year={2020}, doi={10.1000/xyz123}}
@misc{lee19, author={Lee, Kim}, title={Deep widgets}, year={2019}, eprint={1906.01234}, archivePrefix={arXiv}}
"""
BBL = (
    "\\begin{thebibliography}{2}\n"
    "\\bibitem[Smith and Doe(2020)]{smith20} J.~Smith and J.~Doe.\n\\newblock Widgets at scale.\n"
    "\\newblock doi:10.1000/xyz123.\n"
    "\\bibitem[Lee(2019)]{lee19} K.~Lee.\n\\newblock Deep widgets.\n\\newblock arXiv:1906.01234.\n"
    "\\end{thebibliography}\n"
)


def test_latex_conversion_variants() -> None:
    numeric = latex.extract_latex(_tar({"main.tex": MAIN, "sec2.tex": SEC2, "refs.bib": BIB})).text.replace("\xa0", " ")
    assert "## Introduction" in numeric and "## References" in numeric
    assert "[1, 2]" in numeric and "[see 2, p. 3]" in numeric and "hidden" not in numeric
    assert "doi:10.1000/xyz123" in numeric and "arXiv:1906.01234" in numeric
    assert "[2] Kim Lee" in numeric and "bibliographystyle" not in numeric

    author_year = latex.extract_latex(_tar({"main.tex": MAIN, "sec2.tex": SEC2, "main.bbl": BBL})).text
    assert "(Smith and Doe, 2020; Lee, 2019)" in author_year and "Lee (2019)" in author_year
    assert "arXiv:1906.01234" in author_year

    single = gzip.compress(MAIN.replace(r"\input{sec2}", "").encode())
    assert "Sparse Widgets" in latex.extract_latex(single).text

    for bad in ("/etc/passwd", "../evil.tex"):
        with pytest.raises(latex.LatexError, match="unsafe path"):
            latex.extract_latex(_tar({bad: MAIN}))
    with pytest.raises(latex.LatexError, match="no main"):
        latex.extract_latex(_tar({"a.tex": "just text"}))


def test_arxiv_bundle_ingests_with_sidecar_identity(tmp_path: Path, monkeypatch) -> None:
    service = IngestService(Settings(tmp_path))
    bundle = _tar({"main.tex": MAIN, "sec2.tex": SEC2, "refs.bib": BIB})

    def opener(request, timeout=0):
        url = request.full_url
        body = (
            b"<feed><entry><id>http://arxiv.org/abs/2105.01234v2</id><title>Sparse\n Widgets</title></entry></feed>"
            if "export.arxiv.org" in url else bundle
        )
        class Response(io.BytesIO):
            headers = {"Content-Type": "application/gzip"}
            def __enter__(self): return self
            def __exit__(self, *a): return False
        return Response(body)

    fetcher = ArxivService(service.settings, ArxivClient(opener=opener, sleep=lambda _: None, min_interval=0))
    report = fetcher.fetch(["2105.01234", "s2_nothing"])
    assert report["results"]["2105.01234"] == "fetched arxiv_2105.01234v2.tar.gz"
    assert report["results"]["s2_nothing"] == "no_arxiv_id"
    assert fetcher.fetch(["2105.01234"])["results"]["2105.01234"] == "already_fetched"
    name = "arxiv_2105.01234v2.tar.gz"
    assert (service.settings.inbox / (name + ".meta.json")).is_file()

    run = service.ingest()
    assert len(run["imported"]) == 1
    revision = service.settings.artifacts / run["imported"][0]["revision_id"]
    assert "[1, 2]" in (revision / "raw.txt").read_text(encoding="utf-8")
    meta = json.loads((revision / "source.meta.json").read_text(encoding="utf-8"))
    assert meta["arxiv_id"] == "2105.01234" and meta["sha256"] == sha256(bundle).hexdigest()
    found, _ = _with_sidecar_identifiers(({}, "structure"), revision)
    assert found == {"arxiv": "2105.01234"}


def test_reference_matching_sees_s2_stub_identifiers() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE publications(publication_id VARCHAR, state VARCHAR)")
    con.execute("CREATE TABLE s2_records(subject_kind VARCHAR, subject_id VARCHAR, s2_id VARCHAR, external_ids JSON)")
    con.execute("INSERT INTO publications VALUES ('s2_abc', 's2_stub'), ('pub_1', 'finalized')")
    con.execute(
        "INSERT INTO s2_records VALUES ('publication', 's2_abc', 'abc', '{\"ArXiv\": \"2105.01234\", \"DOI\": \"10.1000/X\"}'),"
        " ('publication', 'pub_1', 'def', '{\"ArXiv\": \"2105.01234\"}')"
    )
    assert stub_identifier_hits(con, arxivs=["2105.01234"], dois=["10.1000/x"]) == {
        "s2_abc": {"arxiv": "2105.01234", "doi": "10.1000/x"}
    }


def test_braced_natbib_label_keeps_document_balanced() -> None:
    main = (
        "\\documentclass{article}\n\\begin{document}\nSee \\citep{un22}.\n"
        "\\begin{thebibliography}{1}\n\\bibitem[{United Nations(2022)}]{un22}\nUN report.\n"
        "\\end{thebibliography}\n\\end{document}\n"
    )
    result = latex.extract_latex(_tar({"main.tex": main}))
    assert "United Nations, 2022" in result.text
