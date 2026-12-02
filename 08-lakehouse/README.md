# Data Formats and Lakehouse

**Scope:** Analytical file formats, object-storage data lakes, table formats, catalogs, and lakehouse reliability.

## Question collections

- [Delta Lake engineering](questions/01-delta-lake-engineering.md) — large-scale CDC MERGE, source deduplication, idempotency, concurrent writers, small-file maintenance, and retention safety.
- [File formats and cross-engine interoperability](questions/02-file-formats-and-interoperability.md) — Parquet internals, Hive/Spark compatibility, logical types, partition discovery, compression, large gzip CSV ingestion, and XML parsing.
- [Apache Iceberg engineering](questions/03-apache-iceberg-engineering.md) — multi-engine table design, metadata and catalog mechanics, CDC and row-level deletes, schema/partition evolution, concurrency, maintenance, and recovery.
- [Table-format selection and interoperability](questions/04-table-format-selection-and-interoperability.md) — Iceberg, Delta Lake, and Hudi commit models, CDC semantics, protocol compatibility, workload selection, maintenance, and cross-engine validation.

## Detailed answer collections

- [Delta Lake engineering — detailed answers](answers/01-delta-lake-engineering-answers.md)
- [File formats and cross-engine interoperability — detailed answers](answers/02-file-formats-and-interoperability-answers.md)
- [Apache Iceberg engineering — detailed answers](answers/03-apache-iceberg-engineering-answers.md)
- [Table-format selection and interoperability — detailed answers](answers/04-table-format-selection-and-interoperability-answers.md)

## Planned coverage

- CSV, JSON, XML, Avro, Parquet, and ORC; row versus columnar storage.
- Compression, encoding, predicate pushdown, and file sizing.
- Apache Iceberg, Delta Lake, and Apache Hudi architecture and trade-offs.
- Catalogs, metadata files, manifests, snapshots, and table commits.
- Schema and partition evolution, time travel, compaction, and concurrent writes.
- Object-store commit protocols, orphan files, and recovery.

The lakehouse collection is **in progress**, not comprehensive. The new comparison collection adds a decision framework across Iceberg, Delta Lake, and Hudi; the dedicated Iceberg and Delta collections retain deeper format-specific engineering detail. The comparison is version-sensitive and instructional; no Spark, Flink, Trino, Delta, Iceberg, or Hudi runtime was executed for it. Explain the distinction between a file format, a catalog, and a table format.
