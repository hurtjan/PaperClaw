"""Leaf shared by the command modules and the script engine: errors, session paths, and the small readers several
commands use (locator parsing, line windows, abstract)."""
from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path
from typing import Any

from . import search_index


class CliError(Exception):
    """A user-facing failure: printed to stderr without a traceback."""


class EngineError(Exception):
    """A user-facing failure inside a built-in (becomes a `# error:` line)."""


# ------------------------------------------------------------------ session paths

def overflow_root() -> Path:
    """Directory holding all session folders: PAPERCLAW_OVERFLOW_DIR, else `<TMPDIR>/paperclaw`."""
    if os.environ.get("PAPERCLAW_OVERFLOW_DIR"):  # optional override of the overflow root
        return Path(os.environ["PAPERCLAW_OVERFLOW_DIR"])
    return Path(os.environ.get("TMPDIR") or tempfile.gettempdir()) / "paperclaw"


def next_overflow(directory: Path) -> Path:
    """Path of the next unused `out<N>.tsv` in the session directory (created if missing); the file itself is not written."""
    directory.mkdir(parents=True, exist_ok=True)
    used = [int(m.group(1)) for p in directory.glob("out*.tsv") if (m := re.fullmatch(r"out(\d+)\.tsv", p.name))]
    return directory / f"out{max(used, default=0) + 1}.tsv"


def session_dir(key: str | None) -> Path:
    """Folder of one query session under the overflow root ("default" when no key); a key outside
    1-64 characters of letters, digits, `_.-` (or starting with a dot) raises EngineError."""
    key = key or "default"
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", key) or key.startswith("."):
        raise EngineError("key must be 1-64 characters of letters, digits, _ . -")
    return overflow_root() / key


# ------------------------------------------------------------------ shared readers

def src_locator(text: str) -> dict[str, Any]:
    """Parse a `<pub>[:L12|:L12-L30|:S<section>|:abstract]` locator (search_index.parse_src); a bad one raises CliError."""
    try:
        return search_index.parse_src(text)
    except ValueError as exc:
        raise CliError(str(exc)) from exc


def known_pub(svc, pub: str) -> None:
    if svc.publication(pub) is None:
        raise CliError(f"unknown publication id: {pub}")


def n_lines(svc, pub: str) -> int:
    """Number of text lines of a publication (0 when it has none); an unknown publication raises CliError."""
    result = svc.text(pub, lines="L1-L1")
    if "error" in result:
        raise CliError(result["error"])
    return int(result["n_lines"] or 0)


def lines_of(svc, pub: str, lo: int, hi: int) -> tuple[dict[int, str], int]:
    """{line_no: text} for lo..hi (clipped to the text) and n_lines. Raises CliError (unknown pub / no text)."""
    result = svc.text(pub, lines=f"L{lo}-L{hi}")
    if "error" in result:
        raise CliError(result["error"])
    out = {}
    for e in result["lines"]:
        a, _, t = e.partition(" ")
        out[int(a[1:])] = t
    return out, int(result["n_lines"] or 0)


def abstract_text(svc, pub: str) -> str:
    """The paper's abstract (the `papers` view's source: publications.abstract). Raises CliError."""
    item = svc.publication(pub)
    if item is None:
        raise CliError(f"unknown publication id: {pub}")
    text = str(item.get("abstract") or "").strip()
    if not text:
        raise CliError(f"{pub} has no abstract")
    return text
