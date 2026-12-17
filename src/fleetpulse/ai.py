"""Credential-free retrieval and guarded SQL helpers for local demonstrations."""
from __future__ import annotations

import re
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
ALLOWED_TABLES = {"gold_fact_trips", "gold_fuel_anomalies", "gold_maintenance_risk", "gold_dim_truck_scd2"}
BLOCKED = re.compile(r"\b(insert|update|delete|drop|alter|create|attach|detach|copy|export|import|install|load|call|pragma|set|begin|commit|rollback)\b", re.I)


def validate_readonly_sql(sql: str) -> str:
    """Allow one SELECT over the Gold catalog tables only."""
    query = sql.strip().rstrip(";").strip()
    if not re.match(r"(?is)^select\b", query) or BLOCKED.search(query) or ";" in query:
        raise ValueError("Only a single read-only SELECT statement is allowed")
    referenced = {name.lower() for name in re.findall(r"(?i)\b(?:from|join)\s+([a-z_][a-z0-9_]*)", query)}
    if not referenced or not referenced.issubset(ALLOWED_TABLES):
        raise ValueError("Query may read only approved Gold tables")
    return query


def query_gold(sql: str, database: Path | None = None):
    query = validate_readonly_sql(sql)
    db_path = database or ROOT / "data" / "fleetpulse.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as connection:
        return connection.execute(query).df()


def retrieve_context(question: str, documents: list[str] | None = None, top_k: int = 3) -> list[str]:
    """Return simple lexical matches; this is a transparent local RAG baseline, not an LLM."""
    if documents is None:
        paths = [ROOT / "README.md", ROOT / "docs" / "BUSINESS_RULES.md", ROOT / "docs" / "DATA_FLOW.md"]
        documents = [p.read_text(encoding="utf-8") for p in paths if p.exists()]
    tokens = set(re.findall(r"[a-z0-9]+", question.lower()))
    ranked = []
    for document in documents:
        for paragraph in re.split(r"\n\s*\n", document):
            if paragraph.strip():
                terms = set(re.findall(r"[a-z0-9]+", paragraph.lower()))
                ranked.append((len(tokens & terms) / max(len(tokens), 1), paragraph.strip()))
    return [paragraph for score, paragraph in sorted(ranked, reverse=True)[:top_k] if score > 0]
