# Lakehouse Table-Format Selection and Interoperability — Detailed Answers

<a id="q-lake-format-001"></a>

## Q-LAKE-FORMAT-001 — Choose Between Apache Iceberg, Delta Lake, and Apache Hudi for a Multi-Engine CDC Platform

[Back to question](../questions/04-table-format-selection-and-interoperability.md#q-lake-format-001)

### 1. Start with the workload and interoperability contract

There is no universally best table format. The decision depends on the write pattern, query engines, CDC requirements, operational maturity, and the exact versions and features supported by every reader and writer.

For this scenario, I would shortlist Iceberg first if broad multi-engine SQL interoperability and independent engine access are the dominant requirements. I would evaluate Hudi seriously for record-key-centric, high-frequency CDC ingestion where its indexing, timeline, incremental-query, and Merge-on-Read capabilities match the workload. I would favor Delta Lake where the platform is Spark-centric and its transaction-log ecosystem, MERGE workflow, streaming integration, and available connectors satisfy the actual consumer matrix.

That is a starting hypothesis, not a final answer. The team must test the specific Spark, Flink, and Trino releases and connector versions. Feature-level support matters more than a marketing-level statement that a format is supported.

### 2. Separate the layers

- **Parquet** is a columnar file format. It describes how rows and columns are encoded inside individual files. It does not, by itself, define a transactional table snapshot, atomic multi-file commit, concurrent-writer protocol, row-level delete semantics, or a durable change feed.
- **A table format** defines how a collection of data and metadata files represents a logical table over time. It provides mechanisms for commits, snapshots, schema metadata, deletes, and maintenance.
- **A catalog** provides table discovery and coordination of table identifiers and metadata locations. Depending on the architecture, it may also participate in commit coordination, authorization, or namespace management. A catalog is not the same thing as the table format.

A Parquet directory plus a metastore is not automatically a transactional lakehouse table. Two writers can produce files, but without a shared commit protocol readers may see partial output, duplicate data, or inconsistent listings.

### 3. Compare the metadata and commit models

| Area | Apache Iceberg | Delta Lake | Apache Hudi |
|---|---|---|---|
| Table state | Table metadata points to snapshots; snapshots reference manifests and data/delete files | Transaction log records table actions; checkpoints help reconstruct state | Timeline records requested/inflight/completed actions and tracks file groups/file slices |
| Commit concept | Optimistic metadata commit through the catalog; competing commits validate/retry according to operation and catalog support | Optimistic concurrency control: read, stage writes, validate conflicts, commit a new log version | Atomic timeline commits; concurrency behavior depends on single/multi-writer mode and configured concurrency control |
| Read view | A reader uses a consistent snapshot | A reader uses a consistent snapshot/version | Snapshot queries use the latest completed timeline state |
| Layout model | Data files plus manifests; partition specs can evolve | Data files tracked by transaction log; partitioning and supported clustering/layout features | File groups and file slices; base files and, for MoR, log files |
| Catalog relationship | Catalog is central to loading and committing table metadata | Transaction log is the table's source of truth; catalog integration and table discovery vary | Table metadata and timeline are stored with the table; catalog integration varies |

**Iceberg:** A snapshot represents a consistent table state and references manifest lists/manifests that describe data and delete files. Writers create new metadata optimistically and commit a new metadata location through the catalog. If the base metadata has changed, the writer must validate and retry or fail according to the operation's conflict rules. This model supports schema and partition evolution without requiring every query to understand physical partition paths.

**Delta Lake:** The transaction log is the authoritative record of table changes. A writer reads the current state as needed, writes new data files, then validates whether concurrent commits conflict before publishing a new log version. Readers reconstruct a consistent snapshot from the log and its checkpoints. Table protocol versions and table features declare capabilities that clients must understand.

**Hudi:** The timeline records table actions and their states. File groups organize records, while file slices represent versions of the base/log files in a file group. Copy-on-Write (CoW) rewrites base files for updates; Merge-on-Read (MoR) writes changes to log files and merges them with base files for snapshot reads, with compaction reconciling them later. Hudi also provides incremental and CDC query models tied to its timeline.

Do not reduce these differences to “all three use metadata and ACID.” Their metadata structures, write paths, reader requirements, and maintenance behavior differ materially.

### 4. Updates, deletes, and CDC are not equivalent

**Iceberg**
- Supports row-level deletes through position and equality delete files, with behavior dependent on table format version and engine support.
- Position deletes identify rows by file and position; equality deletes identify rows by one or more equality fields.
- Readers must apply the relevant delete files correctly. Engine support for writing and reading each delete representation must be checked.
- Incremental scan APIs can expose data-file changes between snapshots, but this is not automatically the same as a row-level before/after CDC stream. The consumer must understand what changed and whether it needs current rows, deleted rows, or full change events.

**Delta Lake**
- Supports UPDATE, DELETE, and MERGE through transaction-log commits.
- Without deletion vectors, some row-level changes require rewriting affected data files. Deletion vectors can mark rows as logically deleted without immediately rewriting the Parquet file; later maintenance can materialize the changes.
- Change Data Feed (CDF), when enabled, exposes row-level change events with metadata such as change type and commit version/timestamp. It is not enabled by default, captures changes only after enablement, and follows table retention/cleanup behavior.
- A consumer must account for protocol compatibility and the availability of the relevant CDF versions.

**Hudi**
- Record keys and indexes support locating records for upsert/delete operations.
- CoW rewrites base files during updates; MoR writes changes to log files and merges them with base files for snapshot queries, with compaction managing the base-file representation.
- Hudi offers incremental latest-state queries and CDC queries. These have different semantics: latest-state incremental consumption is not necessarily a complete before/after event stream.
- The chosen query type, table type, record-key strategy, index, and retention policy all affect downstream behavior.

**Critical interview point:** “Exactly once” cannot be inferred from a table format alone. A reliable CDC pipeline also needs a stable source event identity, deterministic ordering/version policy, durable source offsets or checkpoints, idempotent sink behavior, and a recovery strategy for the case where a sink commit succeeds but the source checkpoint does not.

### 5. Concurrency and application-level correctness

All three formats have transactional mechanisms, but the guarantees and supported modes differ.

- Iceberg uses optimistic commits. Concurrent append operations may be easier to reconcile than overlapping rewrites or conflicting metadata changes. The catalog implementation and operation type matter.
- Delta Lake validates concurrent changes and reports conflicts for operations that cannot safely serialize. The application must understand the conflict, refresh/re-read state where appropriate, and retry only when the operation is safe to replay.
- Hudi supports concurrency models that distinguish writers from table services. Its documented single-writer and multi-writer guarantees are not identical; multi-writer behavior depends on configured concurrency control and locking/coordination support.

A robust application should:
1. Assign a stable identity to each source event or batch.
2. Define a deterministic winner for duplicate or out-of-order changes.
3. Persist source progress in a way that can be reconciled with the table commit.
4. Make retries idempotent.
5. Handle optimistic conflict exceptions separately from transient infrastructure failures.
6. Reconcile source counts, target keys, deletes, and high-watermarks after recovery.

A successful atomic table commit does not automatically atomically commit a Kafka/Flink checkpoint, an external database update, and a downstream notification.

### 6. Schema evolution, partition evolution, and protocol compatibility

Iceberg supports schema evolution using field IDs and partition-spec evolution. This helps preserve the logical meaning of fields when names or partition layouts change. Existing data files do not need to be rewritten merely because the partition spec changes, although old and new specs coexist in metadata and query planning must account for both.

Delta Lake supports schema enforcement/evolution and has a protocol that records required reader and writer capabilities. Features such as column mapping, Change Data Feed, deletion vectors, and other table features can raise compatibility requirements. A client that does not understand a required feature may be unable to read or write the table. Some protocol upgrades are not safely reversible simply by reverting application code.

Hudi supports schema evolution, but the practical compatibility contract depends on Hudi table version, writer/reader versions, query engine, and the table's configured features and layout.

For all formats, maintain a compatibility matrix with:
- Engine and exact version.
- Connector/library and exact version.
- Read/write capability.
- Supported table format version/protocol/features.
- Schema changes supported.
- Delete representation supported.
- Time-travel and incremental/CDC behavior.
- Known limitations for the table's chosen layout.

Do not enable a new table feature until every required reader and writer has been tested against it.

### 7. Match the format to the workload

| Workload | Initial candidate | Why / caveat |
|---|---|---|
| Read-heavy analytics with several independent engines | Iceberg | Strong fit for multi-engine table access and partition evolution; verify each engine's delete and format-version support |
| Spark-centric batch and streaming lakehouse | Delta Lake | Mature Spark transaction-log and MERGE workflows; validate non-Spark connector support and table-feature protocol |
| Frequent keyed upserts and CDC with low write latency | Hudi MoR | Log-based updates can reduce synchronous base-file rewrite cost; snapshot reads and compaction need operational attention |
| Slow-changing reference or curated analytical tables | Iceberg or Delta CoW-style writes / Hudi CoW | Simpler read path may be preferable; benchmark actual update volume and engine ecosystem |
| Mixed workload with distinct table classes | Potentially more than one | Only justified when workload gains outweigh duplicated skills, tooling, governance, maintenance, and support burden |

Do not select Hudi MoR merely because updates are frequent: measure snapshot-query cost and compaction backlog. Do not select Delta because Spark is present if Trino/Flink interoperability is a hard requirement and the exact features are unsupported. Do not select Iceberg on the assumption that every engine supports every delete or branch feature identically.

### 8. Maintenance and retention are part of the design

- **Iceberg:** compact small data files when needed, rewrite manifests where useful, expire snapshots according to recovery and incremental-consumer requirements, and remove orphan files only after a safety interval and a reliable reference analysis.
- **Delta Lake:** optimize file layout where justified, manage transaction-log/checkpoint retention, and use VACUUM according to the required time-travel and reader safety window. If deletion vectors are enabled, understand when physical purge/rewrite is required.
- **Hudi:** schedule compaction for MoR tables, clustering where beneficial, and cleaning/archive according to timeline and incremental-consumer requirements. Log growth and compaction lag affect snapshot-query behavior.

A maintenance job can destroy the ability to time travel or consume old incremental changes if retention is shorter than downstream recovery needs. Define retention from the longest supported consumer outage, replay window, audit requirement, and recovery objective—not from a convenient default.

Orphan cleanup is especially dangerous when a writer is still producing files or a commit is in flight. Use the format's supported procedures, an adequate age threshold, and coordination with active writers. Never delete files by listing a prefix and guessing which objects are unused.

### 9. Interoperability proof of concept

Before selecting a format, create a small representative table and test every required operation from every engine. A useful matrix includes:

| Test | Spark | Flink | Trino |
|---|---|---|---|
| Create/read baseline table | Required | Required if used | Required |
| Append and read committed snapshot | Required | Required if writer | Required |
| Concurrent append writers | Required | Required if writer | Validate readers during writes |
| Update, delete, and merge | Required | Required if writer | Read support required; write only if planned |
| Position/equality deletes or deletion vectors/log merge | Validate chosen representation | Validate | Validate |
| Add/rename/widen columns | Required | Required if writer | Required |
| Partition/layout evolution | Required | Required if writer | Required |
| Time travel/snapshot selection | Required | Required if used | Required |
| Incremental/CDC consumption | Validate exact contract | Validate exact contract | Validate if consumed |
| Commit conflict and retry | Required | Required | Not usually a writer unless configured |
| Maintenance while readers are active | Required | Required if writer | Validate |
| Recovery after writer/checkpoint failure | Required | Required | Validate consumer restart |

Record correctness, not just whether a command runs. Compare row counts, primary/business keys, delete visibility, schema interpretation, snapshot IDs/versions, and incremental offsets. Include a test where one engine writes a feature and another engine attempts to read it.

### 10. Proof-of-concept measurements

Measure:
- End-to-end source-to-visible latency, not only writer task duration.
- Append and upsert throughput at representative update ratios.
- Query latency for full scans, selective filters, joins, and metadata-heavy planning.
- Bytes read/written, file counts and sizes, log/manifest metadata volume.
- Read and write amplification.
- Compaction/clustering/optimization duration and resource consumption.
- Commit conflict rate and retry cost under realistic concurrency.
- Recovery time after a failed writer or consumer.
- Storage retained for time travel, CDC, and recovery.
- Engineering effort: connector gaps, operational runbooks, upgrades, and debugging complexity.

Run tests with representative data skew, partition distribution, late events, duplicate events, deletes, and concurrent writers. A small happy-path benchmark is not enough.

### 11. Challenge A — Mixed-engine CDC platform

A reasonable design is to pick one authoritative table format based on the strictest cross-engine requirement, then assign clear writer ownership:

- Flink owns continuous CDC ingestion and checkpointed source progress.
- Spark owns bounded backfills and scheduled enrichment, but it must coordinate with the streaming writer through the table format's supported concurrency model.
- Trino is read-only unless there is a deliberate, tested use case for writes.
- A durable raw CDC log or landing layer preserves source events for replay and audit.
- The pipeline deduplicates by source primary key plus source version/LSN/sequence, handles tombstones, and makes sink writes idempotent.
- Maintenance is scheduled around ingestion and reader needs; retention is aligned with the replay and recovery SLA.

If the team chooses Iceberg, verify Flink and Spark writer/catalog compatibility and Trino support for the selected format version and delete files. If it chooses Hudi, verify the chosen MoR/CoW mode, record-key/index strategy, and the exact Trino snapshot-read capabilities. If it chooses Delta, verify Flink/Trino connectors and the protocol/features used by the table; do not infer feature parity from basic Delta read support.

The table format cannot by itself guarantee atomicity across the source CDC checkpoint, table commit, and downstream side effects. Use a durable source offset/checkpoint protocol, deterministic event IDs, idempotent writes, and reconciliation.

### 12. Challenge B — Feature compatibility incident

1. Stop further feature enablement and identify the exact table, protocol/table version, enabled features, and commit that introduced the incompatibility.
2. Capture the failing Trino version, connector version, error message, and the table metadata/protocol declaration. Confirm whether the problem is a reader protocol requirement, an unsupported delete representation, a catalog issue, or a separate connector defect.
3. Contain the incident by routing queries to a compatible reader, rolling forward the connector/engine after testing, or restoring service from a compatible table copy/replica. Avoid concurrent ad hoc writes during recovery.
4. Do not assume reverting the Spark library or dropping a table property downgrades the table safely. Some protocol upgrades/features are irreversible or require a documented feature-drop procedure with history/retention consequences.
5. If the feature cannot be safely removed, keep the affected table on compatible readers or migrate to a new table with an explicitly supported protocol. Validate data and CDC continuity before switching consumers.
6. Add a pre-deployment compatibility gate that checks every reader and writer version against the planned protocol/features, plus a canary table test. Treat protocol upgrades as data-platform migrations, not ordinary library upgrades.

### 13. Interviewer evaluation signals

- **Weak:** Picks a format by popularity, calls Parquet a table format, or claims that all three have identical ACID/CDC semantics.
- **Competent:** Explains the metadata/commit models and matches a format to a stated workload.
- **Strong:** Understands delete representations, CDC contracts, protocol compatibility, maintenance retention, and concurrency failure handling.
- **Exceptional:** Builds a version-specific interoperability test matrix, distinguishes source checkpoint atomicity from table commits, quantifies read/write amplification and maintenance cost, and proposes a safe migration/rollback strategy.

### References

- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [Iceberg table specification](https://iceberg.apache.org/spec/)
- [Iceberg schema and partition evolution](https://iceberg.apache.org/docs/latest/evolution/)
- [Delta Lake documentation](https://docs.delta.io/)
- [Delta Lake concurrency control](https://docs.delta.io/concurrency-control/)
- [Delta Lake protocol and feature compatibility](https://docs.delta.io/versioning/)
- [Delta Lake Change Data Feed](https://docs.delta.io/delta-change-data-feed/)
- [Delta Lake deletion vectors](https://docs.delta.io/delta-deletion-vectors/)
- [Apache Hudi table and query types](https://hudi.apache.org/docs/table_types/)
- [Apache Hudi concurrency control](https://hudi.apache.org/docs/concurrency_control/)
- [Apache Hudi timeline](https://hudi.apache.org/docs/timeline/)

Version-sensitive behaviors must be checked against the exact release documentation used by the deployment. The examples and decision framework are instructional; no Spark, Flink, Trino, Delta, Iceberg, or Hudi runtime was executed as part of this contribution.
