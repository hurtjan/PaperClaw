"""The query guide: prompts/query.md is a short brief followed by `## topic: <name>` sections.

`guide_text()` returns the brief, `guide_text("<topic>")` one topic. The `{{COMMANDS}}` placeholder is filled with a table
generated from commands.REGISTRY, so the guide cannot drift from the commands."""
from __future__ import annotations

import re
from functools import lru_cache
from importlib.resources import files

from .commands import REGISTRY

_TOPIC = re.compile(r"(?m)^## topic: (\S+)[ \t]*$")


@lru_cache(maxsize=1)
def _source() -> str:
    return files("paperclaw_mcp").joinpath("prompts", "query.md").read_text(encoding="utf-8")


def _split(text: str) -> tuple[str, dict[str, str]]:
    marks = list(_TOPIC.finditer(text))
    brief = text[:marks[0].start()] if marks else text
    topics = {m.group(1): text[m.start(): marks[i + 1].start() if i + 1 < len(marks) else len(text)].strip() + "\n"
              for i, m in enumerate(marks)}
    return brief.strip() + "\n", topics


def _synopsis(cmd) -> str:
    parts = []
    for a in cmd.args:
        kw, first = a.kw, a.names[0]
        if first.startswith("-"):
            parts.append(f"[{first}" + ("" if kw.get("action") in ("store_true", "store_false") else " X") + "]")
        else:
            name = first.upper()
            parts.append(f"[{name}]" if kw.get("nargs") == "?" else f"{name}..." if kw.get("nargs") in ("*", "+") else name)
    return " ".join(parts)


def commands_table() -> str:
    """Markdown table of all registered commands: name, synopsis, help and output columns."""
    rows = ["| command | args | what | output columns |", "|---|---|---|---|"]
    for c in REGISTRY.values():
        rows.append(f"| `{c.name}` | `{_synopsis(c)}` | {c.help} | {', '.join(c.columns)} |")
    return "\n".join(rows)


def topics() -> list[str]:
    return list(_split(_source())[1])


def guide_text(topic: str | None = None) -> str:
    """The guide's brief, or the named topic section with the command table filled in; an unknown topic lists the topics."""
    brief, secs = _split(_source())
    if not topic:
        return brief
    name = topic.strip().lower()
    if name not in secs:
        return f"unknown topic {topic}; topics: {', '.join(secs)}"
    return secs[name].replace("{{COMMANDS}}", commands_table())
