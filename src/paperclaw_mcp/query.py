"""Read-only query facade for a published PaperClaw corpus database."""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from .corpus import CorpusStore


_MAX_ROWS = 500


def _plain(value: Any) -> Any:
    """Convert DuckDB scalar values into values suitable for JSON responses."""
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


class QueryService:
    """Expose corpus reads and constrained ad hoc SQL without opening workflow state."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.store = CorpusStore(self.path)

    def _connect(self) -> duckdb.DuckDBPyConnection:
        if not self.path.is_file():
            raise FileNotFoundError(f"corpus database does not exist: {self.path}")
        return duckdb.connect(
            str(self.path),
            read_only=True,
            config={"enable_external_access": "false"},
        )

    def schema(self) -> dict[str, Any]:
        """List tables and columns in the current schema without reading rows."""
        con = self._connect()
        try:
            tables = con.execute(
                """SELECT table_name
                   FROM information_schema.tables
                   WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'
                   ORDER BY table_name"""
            ).fetchall()
            result = []
            for (table_name,) in tables:
                columns = con.execute(
                    """SELECT column_name, data_type, is_nullable, ordinal_position
                       FROM information_schema.columns
                       WHERE table_schema = current_schema() AND table_name = ?
                       ORDER BY ordinal_position""",
                    [table_name],
                ).fetchall()
                result.append({
                    "name": table_name,
                    "columns": [
                        {"name": name, "type": data_type, "nullable": nullable == "YES"}
                        for name, data_type, nullable, _ in columns
                    ],
                })
            return {"tables": result}
        finally:
            con.close()

    def sql(self, query: str, max_rows: int = 50) -> dict[str, Any]:
        """Run one SELECT against the existing corpus and return a bounded result."""
        if not 1 <= max_rows <= _MAX_ROWS:
            raise ValueError(f"max_rows must be between 1 and {_MAX_ROWS}")
        if not query or not query.strip():
            raise ValueError("query must not be empty")

        con = self._connect()
        try:
            statements = con.extract_statements(query)
            if len(statements) != 1:
                raise ValueError("query must contain exactly one statement")
            if statements[0].type != duckdb.StatementType.SELECT:
                raise ValueError("only result-producing SELECT queries are allowed")
            cursor = con.execute(query)
            columns = [description[0] for description in cursor.description or ()]
            fetched = cursor.fetchmany(max_rows + 1)
            truncated = len(fetched) > max_rows
            rows = [
                {name: _plain(value) for name, value in zip(columns, row, strict=True)}
                for row in fetched[:max_rows]
            ]
            return {
                "columns": columns,
                "rows": rows,
                "truncated": truncated,
                "max_rows": max_rows,
            }
        finally:
            con.close()

    def search(self, query: str, limit: int = 20) -> list[dict[str, Any]]:
        return self.store.search_publications(query, limit=limit)

    def publication(self, publication_id: str) -> dict[str, Any] | None:
        return self.store.publication(publication_id)

    def citations(self, publication_id: str) -> list[dict[str, Any]]:
        return self.store.citations_for(publication_id)

    def summaries(self, publication_id: str) -> dict[str, Any]:
        return self.store.summaries_for(publication_id)

    def analysis(self, publication_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        return self.store.analysis_for(publication_id, kind=kind)
