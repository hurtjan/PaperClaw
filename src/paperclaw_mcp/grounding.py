"""Grounding commands: `cite` builds {src:...} tags with a quote, `check` verifies the tags (and untagged paragraphs) of an answer."""
from __future__ import annotations

import bisect
import re

from . import rows, search_index
from .cmdbase import CliError, abstract_text, lines_of
from .sessions import fmt_range

_TAG = re.compile(r'\{src:([^\s:{}"]+):(?:L(\d+)(?:-L(\d+))?|(abstract))(?:\s+"([^"]{0,300})")?\s*\}')
MAX_CHECK_TAGS = 500
_MALFORMED = 'malformed tag (expected {src:<pub>:L<a>[-L<b>] "quote"} or {src:<pub>:abstract "quote"})'
_HEAD = re.compile(r'\{src:[^\s:{}"]+(?::L(\d+)(?:-L(\d+))?|:(abstract))?')


def _norm(text: str) -> str:
    """casefold; every non-alphanumeric character (quotes, dashes, punctuation) -> one space."""
    return re.sub(r"[\W_]+", " ", text.casefold()).strip()


def cite(svc, ns, stdin):
    """Command `cite`: for each locator (`<pub>:L12[-L30]` or `<pub>:abstract`) build a `{src:...}` tag with
    a quote of up to 120 characters taken from the text. Table (src, tag); failures give an empty tag and a note."""
    out, notes = [], []
    for src in ns.src:
        try:
            loc = search_index.parse_src(src)
            if loc["field"] == "abstract":
                abstract_text(svc, loc["publication_id"])
                out.append([src, f'{{src:{loc["publication_id"]}:abstract}}'])
                continue
            if loc["start"] is None:
                raise CliError("needs a line locator <pub>:L12 or <pub>:L12-L30")
            a, b = loc["start"], loc["end"] or loc["start"]
            lines, n = lines_of(svc, loc["publication_id"], a, min(b, a + 60))
            if b > n:
                raise CliError(f"line out of range (n_lines {n})")
            quote = " ".join(t.strip() for _, t in sorted(lines.items()))
            quote = quote.replace('"', "'")
            if len(quote) > 120:
                quote = quote[:120].rsplit(" ", 1)[0].rstrip() if " " in quote[:121] else quote[:120]
            quote = quote.strip()
            if len(_norm(quote).split()) < 3 and len(_norm(quote)) < 15:
                quote = ""          # check would refuse it as too short: cite the range without a quote
            out.append([src, f'{{src:{loc["publication_id"]}:L{a}-L{b}' + (f' "{quote}"}}' if quote else "}")])
        except (CliError, ValueError) as exc:
            out.append([src, ""])
            notes.append(f"{src}: {exc}")
    return rows.Table(["src", "tag"], out, notes)


class _Doc:
    """One publication's full text, normalised once: two joined variants (plain, and hyphen-break join) with line offsets."""

    def __init__(self, lines: list[str]) -> None:
        self.n = len(lines)
        self.variants = []
        for hyphen in (False, True):
            text, starts, nos, join_next = " ", [], [], False
            for no, raw in enumerate(lines, 1):
                piece = _norm(raw)
                if not piece:
                    continue
                if hyphen and join_next:
                    text = text[:-1] if text.endswith(" ") else text
                starts.append(len(text))
                nos.append(no)
                text += piece + " "
                join_next = raw.rstrip().endswith("-")
            self.variants.append((text, starts, nos))

    def spans(self, quote: str) -> list[tuple[int, int]]:
        """(first line, last line) of every occurrence of the quote; `...` / `…` parts must follow each other in order."""
        parts = [p for p in (_norm(x) for x in re.split(r"\.\.\.|…", quote)) if p]
        found = []
        for text, starts, nos in self.variants:
            k = text.find(f" {parts[0]} ")
            while k >= 0:
                end, ok = k + len(parts[0]) + 1, True
                for part in parts[1:]:
                    j = text.find(f" {part} ", end - 1)
                    if j < 0:
                        ok = False
                        break
                    end = j + len(part) + 1
                if not ok:
                    break
                lo = nos[max(bisect.bisect_right(starts, k + 1) - 1, 0)]
                hi = nos[max(bisect.bisect_right(starts, end - 1) - 1, 0)]
                found.append((lo, hi))
                k = text.find(f" {parts[0]} ", k + 1)
        return found


def _load_doc(svc, pub: str) -> "_Doc | str":
    """The cached unit of `check`: a _Doc, or the problem text."""
    if svc.publication(pub) is None:
        return "unknown publication"
    lines = svc.full_text(pub)
    return "no stored text" if lines is None else _Doc(lines)


def _load_abstract(svc, pub: str) -> "_Doc | str":
    try:
        return _Doc([abstract_text(svc, pub)])
    except CliError as exc:
        return "unknown publication" if "unknown publication" in str(exc) else "no abstract"


def _malformed(text: str, pos: int) -> str:
    seg = text[pos:pos + 400]
    head = _HEAD.match(seg)
    if head is None or (head.group(1) is None and head.group(3) is None):
        return "needs a line locator"
    q = seg.find('"', head.end())
    if q < 0 or seg[head.end():q].strip():
        return _MALFORMED
    close = text.find('"', pos + q + 1)
    if close < 0:
        return "malformed tag"
    return "quote too long (max 300)" if close - (pos + q + 1) > 300 else _MALFORMED


def _quote_problem(doc: _Doc, quote_raw: str | None, lines: tuple[int, int] | None = None) -> str:
    """What is wrong with the quote against `doc` ("" = fine); `lines` = the tagged range (None: the abstract)."""
    quote = _norm(quote_raw or "")
    if not quote:
        return "no quote"
    if len(quote.split()) < 3 and len(quote) < 15:
        return "quote too short (min 3 words or 15 chars)"
    spans = doc.spans(quote_raw)
    if lines is None:
        return "" if spans else "quote not found"
    a, b = lines
    if any(a <= lo and hi <= b for lo, hi in spans):
        return ""
    if any(lo <= b and hi >= a for lo, hi in spans):
        lo, hi = next((lo, hi) for lo, hi in spans if lo <= b and hi >= a)
        return f"quote runs past the range: found at {fmt_range(lo, hi)}"
    if spans:
        lo, hi = min(spans, key=lambda x: min(abs(x[0] - b), abs(x[1] - a)))
        return f"quote found at {fmt_range(lo, hi)}, outside {fmt_range(a, b)}"
    return "quote not found"


def _tag_problem(svc, docs: dict, m: re.Match) -> str:
    """The problem with one well-formed tag ("" = ok), loading each publication's text once into `docs`."""
    pub, quote_raw = m.group(1), m.group(5)
    if m.group(4):                       # {src:PUB:abstract "quote"}: checked against the normalised abstract
        key = (pub, "abstract")
        if key not in docs:
            docs[key] = _load_abstract(svc, pub)
        doc = docs[key]
        return doc if isinstance(doc, str) else _quote_problem(doc, quote_raw)
    a = int(m.group(2))
    b = int(m.group(3)) if m.group(3) else a
    a, b = min(a, b), max(a, b)
    if pub not in docs:
        docs[pub] = _load_doc(svc, pub)
    doc = docs[pub]
    if isinstance(doc, str):
        return doc
    if a < 1 or b > doc.n:
        return f"line out of range (n_lines {doc.n})"
    return _quote_problem(doc, quote_raw, (a, b))


def check(svc, ns, stdin):
    """Command `check`: verify every `{src:...}` tag in the answer text given as input against the corpus
    (locator in range, quote present) and flag malformed tags and untagged paragraphs. Table (tag, ok, problem)."""
    text = getattr(ns, "stdin_text", None) or ""
    if not text.strip():
        raise CliError("check needs the answer text as input: run(..., input=<text>) or `paperclaw run --input FILE check`")
    out, docs, notes, n_tags, n_ok, n_bad, seen = [], {}, [], 0, 0, 0, 0
    pos = text.find("{src:")
    while pos >= 0:
        if seen >= MAX_CHECK_TAGS:
            notes.append(f"only the first {MAX_CHECK_TAGS} tags checked")
            break
        seen += 1
        m = _TAG.match(text, pos)
        if m is None:
            ends = [len(text)]
            if (i := text.find("}", pos)) >= 0:
                ends.append(i + 1)
            if (i := text.find("\n\n", pos)) >= 0:
                ends.append(i)
            if (i := text.find("{src:", pos + 1)) >= 0:
                ends.append(i)
            n_bad += 1
            out.append([text[pos:min(min(ends), pos + 60)], "no", _malformed(text, pos)])
            pos = text.find("{src:", pos + 5)
            continue
        n_tags += 1
        problem = _tag_problem(svc, docs, m)
        if problem and problem != "no quote":
            ok, n_bad = "no", n_bad + 1
        else:
            ok, n_ok = "yes", n_ok + 1
        out.append([m.group(0), ok, problem])
        pos = text.find("{src:", m.end())
    malformed = sum(1 for r in out if r[2].startswith(("malformed", "needs a line", "quote too long")))
    untagged = _untagged(text)
    for n, para in untagged:
        out.append([f"(paragraph {n}: {' '.join(para.split())[:60]}...)", "no", "no tag"])
    notes.insert(0, f"{n_tags + malformed} tags: {n_ok} ok, {n_bad} problems, {malformed} malformed; {len(untagged)} untagged paragraphs")
    return rows.Table(["tag", "ok", "problem"], out, notes)


def _untagged(text: str) -> list[tuple[int, str]]:
    body, fence = [], False
    for ln in text.splitlines():
        if ln.lstrip().startswith("```"):
            fence = not fence
            continue
        if not fence:
            body.append(ln)
    out = []
    for n, para in enumerate([p.strip() for p in re.split(r"\n\s*\n", "\n".join(body)) if p.strip()], 1):
        if _TAG.search(para) or len(para) < 80 or para[0] in "#|":
            continue
        toks = [t for t in re.split(r"[\s,;]+", para) if t]
        if all(re.fullmatch(r"[\w:.-]+", t) and re.search(r"[_:\d]", t) for t in toks):
            continue
        out.append((n, para))
    return out
