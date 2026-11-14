"""Child process for PDF conversion: ``python -I pdfconvert.py IN_PDF OUT_JSON``.

Run by file path, not ``-m``: this module imports nothing from the package, so a
child does not load the whole service stack. Standard library and docling only.

``IngestService._extract_pdf`` runs this in its own process group under a hard
timeout, so one stuck PDF cannot hang the coordinator server. On success the
child writes ``{"text", "page_count", "status"}`` to OUT_JSON, where ``status``
is the docling ConversionStatus name; the parent decides what to accept. It
exits 0 for every completed conversion and 1, with one line on stderr, when
docling raises.
"""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import json
import sys


def convert(content: bytes) -> dict[str, object]:
    """Convert PDF bytes with docling; returns `{"text": markdown, "page_count": int, "status": docling status name}`."""
    # Same docling options as the in-process converter had: no OCR, table structure on.
    from docling.datamodel.base_models import DocumentStream, InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    options = PdfPipelineOptions()
    options.do_ocr = False
    options.do_table_structure = True
    converter = DocumentConverter(
        format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=options)}
    )
    result = converter.convert(
        DocumentStream(name="source.pdf", stream=BytesIO(content))
    )
    return {
        "text": result.document.export_to_markdown(),
        "page_count": len(result.document.pages),
        "status": result.status.name,
    }


def main(argv: list[str]) -> int:
    """Child-process entry point: convert the PDF in argv[1] and write the JSON payload to argv[2].
    Returns 0, 1 on a conversion error (message on stderr) or 2 on bad usage."""
    if len(argv) != 3:
        sys.stderr.write("usage: python pdfconvert.py IN_PDF OUT_JSON\n")
        return 2
    try:
        payload = convert(Path(argv[1]).read_bytes())
    except Exception as exc:
        sys.stderr.write(f"{type(exc).__name__}: {exc}".replace("\n", " ") + "\n")
        return 1
    Path(argv[2]).write_text(json.dumps(payload), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
