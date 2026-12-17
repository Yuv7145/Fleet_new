# Architecture

```mermaid
flowchart TD
  A[Historical CSV source] --> B[Python batch ingestion]
  B --> C[Bronze Parquet with source metadata]
  C --> D[Silver schema normalization and key checks]
  D --> E{Valid required keys?}
  E -->|No| F[DLQ with rejection reason]
  E -->|Yes| G[Gold facts, alerts, SCD snapshot]
  G --> H[DuckDB transactional catalog]
  G --> I[Streamlit dashboard]
  B --> J[JSON run report]
```

The pipeline uses files for portability, Python/pandas for transformations, Parquet for columnar storage, DuckDB for ACID catalog tables and analytical queries, and Streamlit/Plotly for serving. The source has no event log; the project is batch-oriented. Future cloud object storage or an actual Iceberg/Delta catalog can replace local storage behind the layer boundary.
