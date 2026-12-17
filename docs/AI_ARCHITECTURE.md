# AI and query architecture

The local helper module supports lexical retrieval over project documentation and a read-only SQL gate for the four Gold catalog tables. It is deterministic and runs without model credentials. It does not claim semantic embeddings or generated text-to-SQL: no model call is configured. `OPENAI_API_KEY` is an optional future integration placeholder only; the core pipeline never sends data externally.

The SQL gate allows one `SELECT`, rejects mutation/DDL keywords and multiple statements, and limits tables to Gold outputs. Do not expose it to untrusted users as a security boundary without a SQL parser and stronger sandboxing. A future text-to-SQL model should produce a candidate query that passes this gate before execution.
