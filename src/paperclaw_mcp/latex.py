"""Offline LaTeX source -> markdown text for the normal import pipeline.

``extract_latex(content)`` takes a ``.tex`` file, a gzip of one, or an arXiv
e-print tarball (``.tar.gz`` / ``.tgz``) and returns markdown text. It never
touches the network and writes nothing to disk.

Steps: safe in-memory unpack (no absolute or ``..`` member names, member-count and
size caps) -> main file -> flatten ``\\input``/``\\include``/``\\subfile`` -> numbered
reference list from ``.bbl`` (or the cited entries of a ``.bib``) -> every ``\\cite``
variant rewritten to the marker printed next to that list -> own structure
mapping (headings, lists, captions, math kept verbatim) -> ``pylatexenc`` for the
remaining text -> markdown. DOI / arXiv eprint / URL of each entry stay in the
printed reference text so the bibliography stages capture them.
"""

from __future__ import annotations

import gzip
import io
import re
import tarfile
from dataclasses import dataclass
from pathlib import PurePosixPath

MAX_MEMBERS = 2000
MAX_TOTAL_BYTES = 200 * 1024 * 1024
MAX_FILE_BYTES = 50 * 1024 * 1024
MAX_DEPTH = 8
_TEXT_SUFFIXES = {".tex", ".ltx", ".bbl", ".bib", ".sty"}


class LatexError(Exception):
    """The source cannot be converted (message is shown as the import failure)."""


@dataclass(frozen=True)
class LatexText:
    """Result of a LaTeX conversion: the markdown text, the converter's name and version, and the main .tex file used."""

    text: str
    converter: str
    main_file: str


def _safe_name(name: str) -> str:
    posix = PurePosixPath(name.replace("\\", "/"))
    if posix.is_absolute() or ".." in posix.parts or re.match(r"^[A-Za-z]:", name):
        raise LatexError(f"unsafe path in source bundle: {name!r}")
    return str(PurePosixPath(*[p for p in posix.parts if p not in ("", ".")]))


def unpack(content: bytes) -> dict[str, bytes]:
    """Return ``{relative name: bytes}`` of the text-like files in the bundle."""
    data = content
    if data[:2] == b"\x1f\x8b":
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(data)) as handle:
                data = handle.read(MAX_TOTAL_BYTES + 1)
        except (OSError, EOFError) as exc:
            raise LatexError("source is not a readable gzip file") from exc
        if len(data) > MAX_TOTAL_BYTES:
            raise LatexError("decompressed source exceeds the size cap")
    files: dict[str, bytes] = {}
    if data[257:262] == b"ustar" or _is_tar(data):
        total = 0
        try:
            with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
                members = archive.getmembers()
                if len(members) > MAX_MEMBERS:
                    raise LatexError("source bundle has too many files")
                for member in members:
                    name = _safe_name(member.name)
                    if member.isdir():
                        continue
                    if not member.isreg():
                        continue  # links, devices: ignored, never followed
                    if member.size > MAX_FILE_BYTES:
                        raise LatexError(f"source file too large: {name}")
                    total += member.size
                    if total > MAX_TOTAL_BYTES:
                        raise LatexError("source bundle exceeds the size cap")
                    if PurePosixPath(name).suffix.lower() in _TEXT_SUFFIXES:
                        handle = archive.extractfile(member)
                        if handle is not None:
                            files[name] = handle.read()
        except tarfile.TarError as exc:
            raise LatexError("source is not a readable tar archive") from exc
    else:
        files["main.tex"] = data
    return files


def _is_tar(data: bytes) -> bool:
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            return archive.next() is not None
    except tarfile.TarError:
        return False


def _decode(raw: bytes) -> str:
    for encoding in ("utf-8-sig", "latin-1"):
        try:
            return raw.decode(encoding).replace("\r\n", "\n").replace("\r", "\n")
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


# --- main file, flattening ---------------------------------------------------

_COMMENT = re.compile(r"(?<!\\)((?:\\\\)*)%.*$", re.MULTILINE)


def strip_comments(text: str) -> str:
    return _COMMENT.sub(lambda m: m.group(1), text)


def find_main(files: dict[str, str]) -> str:
    """Name of the main .tex file: one with \\documentclass and \\begin{document}; prefers one with a
    matching .bbl, then the longest. Raises LatexError when there is none."""
    candidates = [
        name for name, text in files.items()
        if name.endswith((".tex", ".ltx"))
        and r"\documentclass" in strip_comments(text)
        and r"\begin{document}" in strip_comments(text)
    ]
    if not candidates:
        raise LatexError("no main LaTeX file (\\documentclass with \\begin{document}) in the source")
    stems = {PurePosixPath(n).with_suffix("").as_posix() for n in files if n.endswith(".bbl")}

    def rank(name: str) -> tuple[int, int, str]:
        has_bbl = PurePosixPath(name).with_suffix("").as_posix() in stems
        return (0 if has_bbl else 1, -len(files[name]), name)

    return sorted(candidates, key=rank)[0]


_INPUT = re.compile(r"\\(?:input|include|subfile)\s*\{([^}]+)\}")


def _lookup(files: dict[str, str], name: str, base: str) -> str | None:
    options = [name, name + ".tex"]
    for option in options:
        for prefix in (base, ""):
            joined = str(PurePosixPath(prefix) / option) if prefix else option
            try:
                joined = _safe_name(joined)
            except LatexError:
                continue
            if joined in files:
                return joined
    return None


def flatten(files: dict[str, str], main: str) -> str:
    """The main file with comments stripped and \\input/\\include/\\subfile expanded inline (depth-limited; cycles and missing files dropped)."""
    def expand(name: str, depth: int, seen: tuple[str, ...]) -> str:
        text = strip_comments(files[name])
        if depth >= MAX_DEPTH:
            return text
        base = str(PurePosixPath(name).parent)
        base = "" if base == "." else base

        def sub(match: re.Match[str]) -> str:
            target = _lookup(files, match.group(1).strip(), base)
            if target is None or target in seen:
                return ""
            return "\n" + expand(target, depth + 1, seen + (target,)) + "\n"

        return _INPUT.sub(sub, text)

    return expand(main, 0, (main,))


# --- bibliography -------------------------------------------------------------


@dataclass
class Entry:
    """One bibliography item: cite key, printed reference text, and optionally the natbib author label and year."""

    key: str
    body: str  # LaTeX-ish printed reference text
    short: str | None = None  # natbib author part, e.g. "Smith et~al."
    year: str | None = None


def _balanced(text: str, start: int, open_char: str = "{", close_char: str = "}") -> int:
    """Index just after the group opening at ``start`` (or ``len(text)``)."""
    depth = 0
    i = start
    while i < len(text):
        char = text[i]
        if char == "\\":
            i += 2
            continue
        if char == open_char:
            depth += 1
        elif char == close_char:
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)




def parse_bbl(text: str) -> list[Entry]:
    """Entries of a `thebibliography` environment (a .bbl file or inline block), one per \\bibitem; empty if there is none."""
    text = strip_comments(text)
    match = re.search(r"\\begin\{thebibliography\}\s*\{[^}]*\}", text)
    if match is None:
        return []
    end = text.find(r"\end{thebibliography}")
    body = text[match.end(): end if end >= 0 else len(text)]
    entries: list[Entry] = []
    position = 0
    while True:
        found = re.search(r"\\bibitem", body[position:])
        if found is None:
            break
        i = position + found.end()
        while i < len(body) and body[i] in " \t\n":
            i += 1
        label = None
        if i < len(body) and body[i] == "[":
            close = _balanced(body, i, "[", "]")
            label = body[i + 1: close - 1]
            i = close
            while i < len(body) and body[i] in " \t\n":
                i += 1
        if i >= len(body) or body[i] != "{":
            position = i
            continue
        close = _balanced(body, i)
        key = body[i + 1: close - 1].strip()
        nxt = re.search(r"\\bibitem", body[close:])
        stop = close + nxt.start() if nxt else len(body)
        text_part = body[close:stop]
        position = stop
        text_part = re.sub(r"\\newblock\s*", " ", text_part)
        text_part = re.sub(r"\\(?:providecommand|expandafter|makeatletter|makeatother)\b.*", "", text_part)
        entry = Entry(key=key, body=re.sub(r"\s+", " ", text_part).strip())
        if label:
            # natbib wraps the label as ``{Author(year)Full}``; stray braces would unbalance the document.
            label = label.replace("{", "").replace("}", "")
            parsed = re.match(r"^(.*?)\((.*?)\)(.*)$", label, re.DOTALL)
            if parsed:
                entry.short = re.sub(r"\s+", " ", parsed.group(1)).strip()
                entry.year = re.sub(r"\s+", " ", parsed.group(2)).strip()
            else:
                entry.short = re.sub(r"\s+", " ", label).strip()
        entries.append(entry)
    return entries


def parse_bib(text: str) -> dict[str, dict[str, str]]:
    """``{key: {field: value}}`` for every entry (braces and quotes unwrapped)."""
    entries: dict[str, dict[str, str]] = {}
    for match in re.finditer(r"@(\w+)\s*([{(])", text):
        kind = match.group(1).lower()
        if kind in {"comment", "string", "preamble"}:
            continue
        close = _balanced(text, match.end() - 1, match.group(2), "}" if match.group(2) == "{" else ")")
        body = text[match.end(): close - 1]
        head, _, rest = body.partition(",")
        fields: dict[str, str] = {"entrytype": kind}
        i = 0
        while i < len(rest):
            field = re.compile(r"\s*([A-Za-z][\w-]*)\s*=\s*").match(rest, i)
            if field is None:
                i += 1
                continue
            i = field.end()
            if i >= len(rest):
                break
            if rest[i] == "{":
                end = _balanced(rest, i)
                value = rest[i + 1: end - 1]
            elif rest[i] == '"':
                end = i + 1
                while end < len(rest) and not (rest[end] == '"' and rest[end - 1] != "\\"):
                    end += 1
                value = rest[i + 1: end]
                end += 1
            else:
                end = i
                while end < len(rest) and rest[end] not in ",\n":
                    end += 1
                value = rest[i:end].strip()
            fields[field.group(1).lower()] = re.sub(r"\s+", " ", value).strip()
            i = end
        entries[head.strip()] = fields
    return entries


def _unbrace(value: str) -> str:
    return re.sub(r"(?<!\\)[{}]", "", value)


def _names(value: str) -> str:
    people = []
    for person in re.split(r"\s+and\s+", value):
        person = person.strip()
        if "," in person:
            last, _, first = person.partition(",")
            person = f"{first.strip()} {last.strip()}".strip()
        people.append(person)
    return ", ".join(p for p in people if p)


def format_bib_entry(key: str, fields: dict[str, str]) -> Entry:
    """Printed reference text for one .bib entry, keeping DOI / arXiv / URL."""
    authors = fields.get("author") or fields.get("editor") or ""
    parts: list[str] = []
    if authors:
        parts.append(_unbrace(_names(authors)) + ".")
    if fields.get("title"):
        parts.append(_unbrace(fields["title"]).rstrip(".") + ".")
    venue = next((fields[f] for f in ("journal", "booktitle", "journaltitle", "publisher", "school", "institution", "howpublished") if fields.get(f)), "")
    detail = ""
    if fields.get("volume"):
        detail += f" {fields['volume']}"
    if fields.get("number"):
        detail += f"({fields['number']})"
    if fields.get("pages"):
        detail += f":{fields['pages'].replace('--', '-')}"
    year = fields.get("year") or (fields.get("date") or "")[:4]
    tail = (venue and _unbrace(venue)) + detail
    if year:
        tail = f"{tail}, {year}" if tail else year
    if tail:
        parts.append(tail.strip() + ".")
    if fields.get("note"):
        parts.append(_unbrace(fields["note"]).rstrip(".") + ".")
    if fields.get("doi"):
        doi = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/)", "", fields["doi"].strip(), flags=re.IGNORECASE)
        parts.append(f"doi:{doi}.")
    eprint = fields.get("eprint")
    if eprint:
        prefix = (fields.get("archiveprefix") or fields.get("eprinttype") or "").strip()
        if prefix.lower() == "arxiv" or re.match(r"^(?:\d{4}\.\d{4,5}|[a-z\-]+(?:\.[A-Z]{2})?/\d{7})", eprint):
            parts.append(f"arXiv:{eprint.strip()}.")
        else:
            parts.append(f"{prefix + ':' if prefix else ''}{eprint.strip()}.")
    if fields.get("url"):
        parts.append(f"\\url{{{fields['url'].strip()}}}")
    return Entry(key=key, body=" ".join(parts))


_CITE = re.compile(
    r"\\(?P<cmd>[Cc]ite[a-zA-Z]*|[Pp]arencite|[Tt]extcite|[Aa]utocite|[Ss]martcite|[Ff]ootcite|nocite)\*?"
    r"(?P<opts>(?:\s*\[[^\]]*\]){0,2})\s*\{(?P<keys>[^}]*)\}"
)


def _cite_kind(cmd: str) -> str:
    lowered = cmd.lower()
    if lowered == "nocite":
        return "nocite"
    if lowered in {"citeauthor"}:
        return "author"
    if lowered in {"citeyear"}:
        return "year"
    if lowered == "citeyearpar":
        return "yearpar"
    if lowered in {"citet", "textcite", "citealt"} or lowered.startswith("citet"):
        return "text"
    return "paren"


def cited_keys(text: str) -> list[str]:
    """Citation keys used in \\cite-style commands, in order of first use, without duplicates."""
    order: list[str] = []
    for match in _CITE.finditer(text):
        for key in (k.strip() for k in match.group("keys").split(",")):
            if key and key not in order:
                order.append(key)
    return order


def rewrite_citations(text: str, entries: list[Entry]) -> tuple[str, str]:
    """Return ``(text with printed markers, "numeric" | "author-year")``."""
    author_year = bool(entries) and all(e.short and e.year for e in entries)
    number = {e.key: i for i, e in enumerate(entries, 1)}
    by_key = {e.key: e for e in entries}

    def marker(match: re.Match[str]) -> str:
        kind = _cite_kind(match.group("cmd"))
        keys = [k.strip() for k in match.group("keys").split(",") if k.strip()]
        if kind == "nocite":
            return ""
        opts = [o.strip()[1:-1].strip() for o in re.findall(r"\[[^\]]*\]", match.group("opts") or "")]
        pre, post = ("", opts[0]) if len(opts) == 1 else (opts[0], opts[1]) if len(opts) == 2 else ("", "")
        if author_year:
            known = [by_key[k] for k in keys if k in by_key]
            unknown = [f"?{k}" for k in keys if k not in by_key]
            if kind == "author":
                return "; ".join(e.short or e.key for e in known) or "; ".join(unknown)
            if kind == "year":
                return ", ".join(e.year or "" for e in known)
            if kind == "text":
                inner = "; ".join(f"{e.short} ({e.year})" for e in known)
                return inner + (f" ({post})" if post else "")
            body = "; ".join(f"{e.short}, {e.year}" for e in known) + ("; " if known and unknown else "") + "; ".join(unknown)
            if post:
                body += f", {post}"
            if pre:
                body = f"{pre} {body}"
            return f"({body})" if kind != "yearpar" else "(" + ", ".join(e.year or "" for e in known) + ")"
        nums = [str(number[k]) if k in number else f"?{k}" for k in keys]
        body = ", ".join(nums)
        if post:
            body += f", {post}"
        if pre:
            body = f"{pre} {body}"
        return f"[{body}]"

    return _CITE.sub(marker, text), "author-year" if author_year else "numeric"


_BIB_COMMANDS = re.compile(
    r"\\(?:bibliographystyle|addbibresource|bibliography|printbibliography)(?![A-Za-z])\s*(?:\[[^\]]*\])?\s*(?:\{[^}]*\})?"
)
_THEBIB = re.compile(r"\\begin\{thebibliography\}.*?\\end\{thebibliography\}", re.DOTALL)


def _reference_block(entries: list[Entry], style: str) -> str:
    lines = [r"\section*{References}", ""]
    for index, entry in enumerate(entries, 1):
        prefix = f"[{index}] " if style == "numeric" else ""
        lines.append(f"{prefix}{entry.body}\n")
    return "\n".join(lines)


def build_document(files: dict[str, str], main: str) -> str:
    """Flattened LaTeX with citations rewritten and one reference list in place of the bibliography commands.
    The entries come from an inline thebibliography, else a .bbl, else cited entries of the .bib files."""
    flat = flatten(files, main)
    bbl_name = PurePosixPath(main).with_suffix(".bbl").as_posix()
    bbl = files.get(bbl_name)
    if bbl is None:
        bbls = [n for n in files if n.endswith(".bbl")]
        bbl = files[bbls[0]] if len(bbls) == 1 else None
    entries: list[Entry] = []
    inline = _THEBIB.search(flat)
    if inline is not None:
        entries = parse_bbl(inline.group(0))
    elif bbl is not None:
        entries = parse_bbl(bbl)
    else:
        bib_sources = [files[n] for n in sorted(files) if n.endswith(".bib")]
        if bib_sources:
            database: dict[str, dict[str, str]] = {}
            for source in bib_sources:
                database.update(parse_bib(strip_comments_bib(source)))
            keys = cited_keys(flat)
            if re.search(r"\\nocite\s*\{\s*\*\s*\}", flat):
                keys = list(database)
            entries = [format_bib_entry(k, database[k]) for k in keys if k in database]
    flat, style = rewrite_citations(flat, entries)
    if entries:
        block = _reference_block(entries, style)
        flat = _THEBIB.sub("", flat)
        flat = re.sub(r"\\(?:bibliographystyle|addbibresource)\s*(?:\[[^\]]*\])?\s*\{[^}]*\}", "", flat)
        replaced = False

        def place(_: re.Match[str]) -> str:
            nonlocal replaced
            if replaced:
                return ""
            replaced = True
            return "\n" + block + "\n"

        flat = re.sub(r"\\(?:bibliography|printbibliography)(?![A-Za-z])\s*(?:\[[^\]]*\])?\s*(?:\{[^}]*\})?", place, flat)
        if not replaced:
            flat = flat.replace(r"\end{document}", block + "\n\\end{document}", 1)
    flat = _BIB_COMMANDS.sub("", flat)
    return flat


def strip_comments_bib(text: str) -> str:
    return re.sub(r"(?m)^\s*%.*$", "", text)


# --- conversion --------------------------------------------------------------

_MATH_ENVS = "equation|align|gather|multline|eqnarray|displaymath|math|flalign"
_MATH = re.compile(
    r"\$\$.+?\$\$|\\\[.+?\\\]|\\\(.+?\\\)|(?<!\\)\$(?:\\.|[^$\\])+\$"
    r"|\\begin\{(?P<env>(?:%s)\*?)\}.*?\\end\{(?P=env)\}" % _MATH_ENVS,
    re.DOTALL,
)
_VERBATIM = re.compile(r"\\begin\{(?P<env>verbatim\*?|lstlisting|minted|Verbatim)\}(?:\[[^\]]*\])?.*?\\end\{(?P=env)\}", re.DOTALL)
_FLOAT = re.compile(r"\\begin\{(?P<env>figure\*?|table\*?|wrapfigure|sidewaystable|sidewaysfigure)\}.*?\\end\{(?P=env)\}", re.DOTALL)
_DROP_ENV = re.compile(
    r"\\begin\{(?P<env>tikzpicture|tabular\*?|tabularx|longtable|picture|filecontents\*?|algorithm\*?|algorithmic)\}.*?\\end\{(?P=env)\}",
    re.DOTALL,
)
_HEADINGS = {"chapter": 1, "section": 2, "subsection": 3, "subsubsection": 4, "paragraph": 5, "subparagraph": 6}
_HEADING = re.compile(r"\\(chapter|section|subsection|subsubsection|paragraph|subparagraph)\*?\s*(?:\[[^\]]*\])?\s*\{")
_ARG_MACRO = re.compile(r"\\(footnote|caption|url|href|title|author|texorpdfstring)\*?\s*(?:\[[^\]]*\])?\s*\{")


def _group(text: str, brace: int) -> tuple[str, int]:
    """Content of the ``{…}`` group opening at ``brace`` and the index after it."""
    end = _balanced(text, brace)
    closed = end > brace + 1 and text[end - 1] == "}"
    return text[brace + 1: end - 1 if closed else end], end


def _map_macros(text: str, mapper) -> str:
    out: list[str] = []
    position = 0
    pattern = _ARG_MACRO
    while True:
        found = pattern.search(text, position)
        if found is None:
            out.append(text[position:])
            return "".join(out)
        out.append(text[position: found.start()])
        brace = found.end() - 1
        content, end = _group(text, brace)
        extra = None
        if found.group(1) in {"href", "texorpdfstring"} and end < len(text) and text[end:end + 1] == "{":
            extra, end = _group(text, end)
        out.append(mapper(found.group(1), content, extra))
        position = end


def _headings(text: str) -> str:
    out: list[str] = []
    position = 0
    while True:
        found = _HEADING.search(text, position)
        if found is None:
            out.append(text[position:])
            return "".join(out)
        out.append(text[position: found.start()])
        content, end = _group(text, found.end() - 1)
        level = _HEADINGS[found.group(1)]
        marker = "@@H%d@@" % min(level, 4)
        out.append(f"\n\n{marker} {content.strip()}\n\n")
        position = end


def _caption(block: str, label: str) -> str:
    found = re.search(r"\\caption\*?\s*(?:\[[^\]]*\])?\s*\{", block)
    if found is None:
        return ""
    content, _ = _group(block, found.end() - 1)
    return f"\n\n{label}: {content.strip()}\n\n"


def _clean_inline(text: str) -> str:
    return re.sub(r"[ \t\xa0]+", " ", text).strip()


def _body_to_markdown(source: str) -> str:
    """Convert a LaTeX fragment to markdown: keep math and verbatim, turn headings, lists, floats and
    abstract into markdown, then let pylatexenc flatten the rest to plain text."""
    from pylatexenc.latex2text import LatexNodes2Text

    stash: list[str] = []

    def keep(value: str) -> str:
        stash.append(value)
        return f"@@K{len(stash) - 1}@@"

    def verbatim(match: re.Match[str]) -> str:
        body = re.sub(r"^\\begin\{[^}]*\}(?:\[[^\]]*\])?\n?|\\end\{[^}]*\}$", "", match.group(0))
        return "\n\n" + keep("```\n" + body.strip("\n") + "\n```") + "\n\n"

    def math(match: re.Match[str]) -> str:
        raw = match.group(0)
        if raw.startswith("$$"):
            return keep(raw)
        if raw.startswith("$"):
            return keep(raw)
        if raw.startswith("\\("):
            return keep("$" + raw[2:-2] + "$")
        if raw.startswith("\\["):
            return keep("$$" + raw[2:-2] + "$$")
        inner = re.sub(r"^\\begin\{[^}]*\}|\\end\{[^}]*\}$", "", raw).strip()
        return "\n\n" + keep("$$" + inner + "$$") + "\n\n"

    source = re.sub(r"\\label\s*\{[^}]*\}", "", source)
    source = re.sub(r"\\(?:eq|auto|c|C|v|page)?ref\*?\s*\{[^}]*\}", "", source)
    text = _VERBATIM.sub(verbatim, source)
    text = _FLOAT.sub(lambda m: _caption(m.group(0), "Table" if "table" in m.group("env") else "Figure"), text)
    text = _DROP_ENV.sub("", text)
    text = _MATH.sub(math, text)
    text = _headings(text)

    def macro(name: str, content: str, extra: str | None) -> str:
        if name == "footnote":
            return f" ({_clean_inline(content)})"
        if name == "url":
            return content
        if name == "href":
            return f"{extra} ({content})" if extra else content
        if name == "texorpdfstring":
            return extra or content
        return ""  # stray caption/title/author outside their blocks

    text = _map_macros(text, macro)
    text = re.sub(r"\\begin\{abstract\}", "\n\n@@H2@@ Abstract\n\n", text)
    text = re.sub(r"\\end\{abstract\}", "\n\n", text)
    text = re.sub(r"\\item\b\s*(?:\[([^\]]*)\])?", lambda m: "\n@@I@@ " + (f"{m.group(1)} " if m.group(1) else ""), text)
    text = re.sub(r"\\(?:begin|end)\{(?:itemize|enumerate|description)\}(?:\[[^\]]*\])?", "\n\n", text)
    text = re.sub(r"\\\\(?:\[[^\]]*\])?|\\newline\b", "\n", text)
    text = re.sub(r"\\(?:par)\b", "\n\n", text)
    try:
        plain = LatexNodes2Text(math_mode="verbatim", keep_comments=False).latex_to_text(text)
    except Exception:  # never fail on odd markup: fall back to a crude strip
        plain = re.sub(r"\\[A-Za-z]+\*?|[{}]", "", text)
    plain = plain.replace("\xa0", " ")
    for level in range(1, 5):
        plain = plain.replace("@@H%d@@" % level, "#" * level)
    plain = plain.replace("@@I@@", "-")
    plain = re.sub(r"@@K(\d+)@@", lambda m: stash[int(m.group(1))], plain)
    plain = re.sub(r"[ \t]+\n", "\n", plain)
    return re.sub(r"\n{3,}", "\n\n", plain).strip() + "\n"


def _front(preamble: str) -> str:
    title = authors = ""

    def grab(name: str, content: str, extra: str | None) -> str:
        nonlocal title, authors
        if name == "title" and not title:
            title = content
        elif name == "author" and not authors:
            authors = content
        return ""

    _map_macros(preamble, grab)
    lines = []
    if title:
        lines.append("# " + _clean_inline(_body_to_markdown(title)))
    if authors:
        names = [_clean_inline(re.sub(r"\s+", " ", a)) for a in re.split(r"\\and\b|\\\\", authors)]
        names = [_body_to_markdown(n).strip() for n in names if n.strip()]
        lines.append("; ".join(n for n in names if n))
    return "\n\n".join(lines)


def convert(document: str) -> tuple[str, str]:
    """Markdown of a complete document (title and authors from the preamble, then the body) and the
    converter label "pylatexenc <version>"."""
    from pylatexenc import __version__ as ver

    begin = document.find(r"\begin{document}")
    preamble = document[:begin] if begin >= 0 else ""
    body = document[begin + len(r"\begin{document}"):] if begin >= 0 else document
    end = body.rfind(r"\end{document}")
    if end >= 0:
        body = body[:end]
    body = re.sub(r"\\(?:maketitle|tableofcontents|appendix|clearpage|newpage|bigskip|medskip|smallskip)\b", "", body)
    parts = [part for part in (_front(preamble), _body_to_markdown(body).strip()) if part]
    return "\n\n".join(parts) + "\n", f"pylatexenc {ver}"


def _tidy(markdown: str) -> str:
    return re.sub(r"\n{3,}", "\n\n", markdown).strip() + "\n"


def extract_latex(content: bytes) -> LatexText:
    """Entry point: unpack a .tex/.tar.gz source bundle and convert it to markdown text; raises LatexError on failure."""
    raw = unpack(content)
    files = {name: _decode(data) for name, data in raw.items()}
    if not files:
        raise LatexError("source bundle holds no LaTeX files")
    main = find_main(files)
    document = build_document(files, main)
    markdown, version = convert(document)
    text = _tidy(markdown)
    if not text.strip():
        raise LatexError("LaTeX source produced no text")
    return LatexText(text=text, converter=version, main_file=main)
