# Interview guide

- **Why this architecture?** The input is a local historical dataset, so a local batch Lakehouse demo is reproducible without cloud spend. A medallion layout separates immutable source evidence, validated records, and business outputs.
- **What does DuckDB do?** It provides an embedded ACID catalog and SQL engine over Parquet. The project does not mislabel Parquet files as Delta or Iceberg tables.
- **How does idempotency work?** Source checksums prevent unnecessary Bronze rewrites. Silver and Gold are deterministic full refreshes, and catalog table replacement is committed transactionally.
- **How does quality work?** Configured keys are deduplicated and required foreign references are checked. Missing/orphan trip and fuel records go to the DLQ with reasons rather than disappearing silently.
- **How does SCD2 work?** Stable surrogate truck keys and effective intervals are written. A changed observed source snapshot can close the old current row and add a new one. The input has only a single current snapshot, so it cannot recreate three years of status history.
- **How are fuel anomalies calculated?** The platform checks trip MPG below 5.2 and purchases above tank capacity. Odometer jumps need a field absent from this source.
- **What does MRI mean here?** The challenge formula is implemented, but this data lacks daily mileage since PM and idle ratio. The current results use documented proxies, not dispatch-grade risk.
- **How does orchestration work?** The callable is exposed through an optional Airflow DAG. Airflow was not available in the inspected runtime, so tested execution used the local script.
- **What is the AI boundary?** Local lexical retrieval and a read-only Gold SQL gate are included. There is no active LLM, embedding model, or external API use.
- **What remains for production?** Add a real CDC/telematics source, daily odometer and idle signals, enforce contracts for all foreign keys, use a transactional open table format on object storage, and deploy Airflow with monitoring.
