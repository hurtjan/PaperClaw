"""Write-once artifact files on disk, one directory per revision.

`ArtifactStore` maps (revision_id, bare file name) to `<root>/<revision_id>/<name>` and rejects
any component that is not a bare name.  Writing is atomic (temp file, then rename) and
idempotent: rewriting identical content returns the existing path, different content raises
ValueError.  It never deletes or overwrites an artifact and knows nothing about the database.
`sha256` hashes bytes to a hex digest.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path


class ArtifactStore:
    """Write-once files of accepted stage outputs, laid out as `<root>/<revision_id>/<name>`."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def revision_path(self, revision_id: str, name: str) -> Path:
        """Path of one artifact file; both parts must be bare names (no separators), else ValueError."""
        if Path(revision_id).name != revision_id or Path(name).name != name:
            raise ValueError("artifact path components must be bare names")
        return self.root / revision_id / name

    def write_once_bytes(self, revision_id: str, name: str, content: bytes) -> Path:
        """Write the file atomically; an existing file with identical bytes is accepted, different bytes
        raise ValueError. Returns the path."""
        path = self.revision_path(revision_id, name)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            if path.read_bytes() != content:
                raise ValueError(f"immutable artifact differs: {name}")
            return path
        temporary = path.with_name(f".{path.name}.tmp")
        temporary.write_bytes(content)
        os.replace(temporary, path)
        return path

    def write_once_text(self, revision_id: str, name: str, content: str) -> Path:
        return self.write_once_bytes(revision_id, name, content.encode("utf-8"))

    def read_text(self, revision_id: str, name: str) -> str:
        return self.revision_path(revision_id, name).read_text(encoding="utf-8")


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()
