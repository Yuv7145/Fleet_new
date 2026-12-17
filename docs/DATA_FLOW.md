# Data flow

1. `data/raw/*.csv` is the supplied source. The pipeline computes SHA-256 checksums and a unique run ID.
2. Bronze snapshots retain source columns and add `_source_file`, `_source_sha256`, `_ingested_at`, and `_batch_id`. Identical source checksums do not rewrite Bronze files.
3. Silver converts date/time columns, keeps the last row for configured duplicate primary keys, and rejects missing required keys into `data/dlq` with source and reason fields.
4. Gold creates a trip fact joined to maintenance risk, a fuel anomaly queue, an observed cost-per-mile mart, and a truck dimension snapshot with surrogate keys and effective dates.
5. DuckDB refreshes queryable tables for Bronze, Silver, and Gold inside a transaction. A pipeline run record and JSON report capture counts and quality summaries.
6. The Streamlit dashboard reads the Gold Parquet output files.

The run is idempotent for identical source inputs at the output level, including DLQ outputs. It is a batch refresh, not incremental event processing. Source corrections update Silver/Gold on the next run; no historical versions can be inferred unless snapshots differ across runs.
