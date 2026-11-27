# Data Formats and Lakehouse

**Scope:** Analytical file formats, object-storage data lakes, table formats, catalogs, and lakehouse reliability.

## Question collections

- [Delta Lake engineering](questions/01-delta-lake-engineering.md) — large-scale CDC MERGE, source deduplication, idempotency, concurrent writers, small-file maintenance, and retention safety.
- [File formats and cross-engine interoperability](questions/02-file-formats-and-interoperability.md) — Parquet internals, Hive/Spark compatibility, logical types, partition discovery, compression, large gzip CSV ingestion, and XML parsing.

## Detailed answer collections

- [Delta Lake engineering — detailed answers](answers/01-delta-lake-engineering-answers.md)
- [File formats and cross-engine interoperability — detailed answers](answers/02-file-formats-and-interoperability-answers.md)

## Planned coverage

- CSV, JSON, XML, Avro, Parquet, and ORC; row versus columnar storage.
- Compression, encoding, predicate pushdown, and file sizing.
- Apache Iceberg, Delta Lake, and Apache Hudi architecture and trade-offs.
- Catalogs, metadata files, manifests, snapshots, and table commits.
- Schema and partition evolution, time travel, compaction, and concurrent writes.
- Object-store commit protocols, orphan files, and recovery.

The lakehouse collection is **in progress**, not comprehensive. Future work should add comparative table-format questions and deeper schema/partition evolution scenarios. Explain the distinction between a file format, a catalog, and a table format.
