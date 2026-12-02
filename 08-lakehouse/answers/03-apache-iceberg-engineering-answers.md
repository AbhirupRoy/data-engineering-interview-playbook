# Apache Iceberg Engineering — Detailed Answers

<a id="q-lake-ice-001"></a>

## Q-LAKE-ICE-001 — Design a Multi-Engine Apache Iceberg CDC Table

[Back to question](../questions/03-apache-iceberg-engineering.md#q-lake-ice-001)

### 1. What Iceberg adds beyond Parquet

Parquet is a columnar **data file format**. It describes how rows and column chunks are encoded inside individual files. It does not, by itself, define a table's current set of files, atomic table updates, snapshot history, schema evolution across files, or concurrent-writer protocol.

Iceberg is an open **table format**. It maintains table state as metadata and snapshots that reference data files. It provides a consistent table view over many files, schema and partition evolution, snapshot-based reads, and a commit protocol. A **catalog** is the discovery and coordination service that maps a table identifier to its current metadata location and provides namespace/table operations. These are separate responsibilities:

| Layer | Responsibility | Example |
|---|---|---|
| Data file format | Encodes rows within a file | Parquet, Avro, ORC |
| Table format | Defines table state, snapshots, manifests, evolution and commit semantics | Apache Iceberg |
| Catalog | Resolves table identifiers and coordinates metadata updates | REST, Hive Metastore, JDBC, Nessie |

A directory of Parquet files may be readable by several engines, but shared readability does not make it a transactionally managed table. Without a common table format and catalog protocol, engines can disagree about which files are committed, how schema changes are interpreted, or how updates and deletes are represented.

### 2. Understand the metadata tree

A useful mental model is:

1. **Table metadata JSON** records the table UUID, schemas and field IDs, partition specifications, properties, snapshot references, and metadata history.
2. A **snapshot** represents one committed state of the table. It identifies the data and delete files that make up that state.
3. A **manifest list** identifies the manifests for a snapshot and stores summary information that helps avoid opening unnecessary manifests.
4. A **manifest** tracks a subset of data or delete files. Entries include file paths, partition values, metrics, and tracking information.
5. **Data files** contain rows, commonly Parquet. Delete files record row deletions using position or equality semantics where supported by the table format version and engine.

The snapshot's live file set is derived from its manifests. Manifests can be reused across snapshots, so every commit does not need to rewrite all file listings. Partition and column metrics allow planning to prune files before reading their data.

Do not describe a manifest as a directory listing or assume that partition directories define the table. Iceberg metadata is authoritative; object-store listing is not the way a reader determines the committed table contents.

### 3. Catalog responsibilities and choices

A catalog resolves a logical identifier such as `analytics.customer` to the table's current metadata and coordinates commits. Catalog choices include:

- **REST catalog:** Clients use a standard REST interface; backend implementation and storage can be managed server-side. It can simplify interoperability when engines support the same REST catalog protocol and authentication configuration.
- **Hive Metastore catalog:** Reuses a Hive Metastore service for table registration and metadata coordination. Engine and Iceberg client compatibility still matters.
- **Hadoop catalog:** Uses a filesystem-oriented layout and atomic file operations for table tracking. It can be useful in constrained deployments but does not provide the same centralized namespace service as a server-backed catalog.
- **Nessie or other transactional catalogs:** Add catalog-level versioning or branching capabilities beyond simple table registration. Their semantics and engine integration must be evaluated separately.

A catalog is not the data itself, and a catalog outage does not necessarily mean the data files have disappeared. Conversely, having the data files does not mean an engine can safely discover the committed table state if its catalog or metadata pointer is unavailable. Recovery must preserve the relationship between the table identifier and the correct metadata file.

### 4. Commit and optimistic concurrency

Writers generally follow this pattern:

1. Read the current table metadata and snapshot.
2. Plan the operation and write new data/delete files without making them visible as committed table contents.
3. Create new manifests, a manifest list, and updated table metadata describing the proposed snapshot.
4. Attempt to atomically replace the catalog's current metadata reference, conditional on the base metadata still being current.
5. If another writer committed first, validate whether the proposed operation can be safely retried against the newer state. Retry only when the operation's semantics and validation rules allow it.

This is optimistic concurrency: writers do not normally hold a table-wide lock for the full duration of data processing. Conflicts are detected at commit time. The exact conflict validation, isolation settings, retry behavior, and supported operations depend on the engine, Iceberg library version, catalog, and operation.

A failed commit can leave unreferenced files. Those files are not part of the committed table snapshot merely because they exist in object storage. Do not manually delete them during incident response; first establish whether any active writer could still commit or whether another metadata reference uses them.

### 5. Table atomicity is not end-to-end exactly-once ingestion

An Iceberg commit makes a table state change visible atomically to readers that load the committed metadata. It does not atomically commit a source-system offset, message acknowledgement, API watermark, or external audit record.

The ingestion application still needs:

- A durable source boundary or offset.
- A stable batch/run identity.
- Deterministic event identity and ordering.
- Deduplication before applying current-state changes.
- A retry protocol that can distinguish a committed table update from a failed or ambiguous client response.
- A checkpoint/offset advancement policy tied to verified table commit outcome.
- Reconciliation between source range, committed snapshot, and resulting target state.

For example, if a Spark job commits a snapshot but the driver loses its connection before recording the source offset, the job may replay the same source range. The table commit protocol does not automatically know that this is a replay. Use an application-level batch ledger, source sequence, idempotent MERGE condition, or equivalent mechanism so the replay does not apply an event twice or regress state.

### 6. Updates and deletes

Append-only ingestion adds new data files. Row-level updates and deletes require the table writer and reader to agree on how changed rows are represented.

Two broad strategies are:

- **Copy-on-write:** Rewrite affected data files with changed contents and commit the replacements. Reads are simpler, but writes may rewrite substantial data when changes are sparse.
- **Merge-on-read:** Write delete files (and new data files for updates) and reconcile them during reads. This can reduce write amplification, but readers must support the relevant delete semantics and may pay additional scan/merge cost. Maintenance may later rewrite data files to materialize changes.

Iceberg format v2 supports position and equality delete files. A position delete identifies a row by data-file path and row position. An equality delete identifies rows by values of one or more equality fields. Their exact read/write support and performance depend on engine and connector versions. Do not assume that every engine handles every delete-file combination identically.

For CDC current-state tables, deduplicate source changes by a source-defined total order before MERGE. Persist enough ordering state to reject stale events. If a delete is physically removed without retaining its source version/tombstone elsewhere, an older replayed insert can resurrect the row. Table-format transactions do not solve that business-level ordering problem.

### 7. Schema evolution and field IDs

Iceberg schemas use stable field IDs to map logical columns to stored file fields. This is important because physical file columns can outlive their original names or appear in files written under older schemas.

A rename should be a metadata schema evolution that preserves the field identity. Dropping a field and adding a new field with the same name is not equivalent: it can assign a new field ID and cause older file values not to map to the new logical field.

For Spark writers and Trino readers:

1. Agree the target Iceberg format version and supported logical types.
2. Use Iceberg-aware table operations rather than rewriting raw Parquet files behind the catalog.
3. Test add, rename, drop, and supported type widening using files written before and after the change.
4. Check nested structs and arrays, decimal precision/scale, timestamp-with/without-time-zone semantics, nullability, and case sensitivity.
5. Roll out schema changes in a reader-compatible sequence. Add nullable fields first where appropriate, deploy readers that tolerate them, then switch writers; treat drops and semantic type changes as coordinated migrations.
6. Verify every engine's connector support before making a change visible to all consumers.

A successful query is not sufficient evidence of semantic compatibility. Compare expected values, types, null behavior, and timestamp interpretation across engines.

### 8. Hidden partitioning and partition evolution

Iceberg partition specs define transforms from source columns, for example `days(event_ts)`, `hours(event_ts)`, `bucket(32, customer_id)`, or `truncate(10, postal_code)`. The engine uses these transforms and file metrics to prune files from predicates on the logical columns. Consumers should filter on `event_ts`, not manually construct a hidden partition column.

Partition evolution creates a new partition spec for new writes while old files retain the spec under which they were written. A table can therefore contain files written using multiple partition layouts. Iceberg plans each file using its associated spec. Changing the spec does not automatically rewrite historical data; a separate rewrite operation is needed if physically reorganizing old files is worthwhile.

Choose partition transforms based on measured query predicates, cardinality, write distribution, and file sizes. Over-partitioning can create small files and excessive metadata. A partition layout is not a substitute for sorting, file sizing, or query-plan analysis.

### 9. Interoperability is a tested compatibility contract

Before enabling Spark writes and Trino reads in production, build a matrix containing the exact versions of:

- Iceberg libraries and table format version.
- Spark and its Iceberg runtime/extensions.
- Trino and its Iceberg connector.
- Catalog implementation and REST/API version where applicable.
- Object-store implementation and authentication/endpoint configuration.

Test at least:

- Create, append, overwrite, MERGE, UPDATE and DELETE operations that the design intends to use.
- Position and equality deletes if used.
- Snapshot reads and time travel.
- Schema add/rename/drop/type widening, including nested fields.
- Partition evolution and pruning on old and new specs.
- Decimal, timestamp, nested, and null values.
- Concurrent writers, commit retries, and reader refresh behavior.
- Catalog failover/restart and ambiguous commit outcomes.

The feature matrix is not a paperwork exercise. A connector may read append-only Iceberg tables correctly but not support a particular delete mode, format version, or procedure. Verify the exact operation paths rather than assuming that the phrase “supports Iceberg” implies feature parity.

### 10. Diagnose metadata-heavy or slow reads

Separate data scan cost from planning cost. Collect:

- Query planning time versus execution time.
- Files considered, files selected, and bytes scanned.
- Manifest count and size, snapshot count, and metadata-file growth.
- Data-file size distribution and delete-file counts.
- Partition and column metrics, including whether filters prune as expected.
- Engine physical plan, task skew, object-store request latency, and file-open overhead.

Inspect Iceberg metadata tables such as `files`, `manifests`, `snapshots`, and `history` where exposed by the engine. Use the results to decide whether the problem is too many small files, poor partition alignment, stale/ineffective statistics, delete-file accumulation, metadata growth, or an engine/catalog issue.

Do not immediately compact the entire table or add more compute. First identify the affected partitions and quantify expected read/write amplification. A targeted rewrite can improve planning and scans while reducing the risk and cost of a full-table rewrite.

### 11. Challenge prompt answers

1. **Spark MERGE succeeds but Trino appears stale:** Confirm the Spark commit actually succeeded and identify its committed snapshot ID. Check which catalog and namespace Trino resolves, whether Trino's catalog/metadata cache requires refresh or has a configured expiration, and whether the query uses a cached result or an older transaction/snapshot. Compare the table metadata location and snapshot IDs seen by both engines. Then verify that the Trino connector supports the table's format version and delete semantics. Distinguish metadata visibility/cache delay from an unsupported operation or an application query filtering issue. Iceberg atomicity does not mean every client cache is synchronously invalidated.
2. **Rename causes wrong values in an older reader:** Suspect a non-Iceberg-aware rewrite or drop-and-add operation that changed field identity, or an older reader that does not correctly support the evolved schema. Check schema history and field IDs, inspect the file schemas, and reproduce with files written before and after the rename. Use the Iceberg schema-evolution API/DDL, preserve field identity, and roll out compatible readers before changing writers. Never rename Parquet fields by rewriting file metadata outside Iceberg and assume the table schema will follow.

### 12. Evaluation signals

- **Weak:** Describes Iceberg as “Parquet with a catalog,” assumes directory listings define the table, or claims catalog transactions provide end-to-end exactly-once ingestion.
- **Competent:** Explains snapshots/manifests, catalogs, atomic metadata commits, and basic schema/partition evolution.
- **Strong:** Separates table guarantees from application CDC semantics, reasons about delete files and field IDs, and proposes a concrete cross-engine compatibility test matrix.
- **Exceptional:** Explains conflict validation, ambiguous commit recovery, multi-spec planning, delete-file read costs, cache visibility, and evidence-led metadata/scan diagnosis without making version-independent claims.

### 13. References

- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [Iceberg table specification](https://iceberg.apache.org/spec/)
- [Iceberg schema and partition evolution](https://iceberg.apache.org/docs/latest/evolution/)
- [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Iceberg terms and catalog concepts](https://iceberg.apache.org/terms/)

---

<a id="q-lake-ice-002"></a>

## Q-LAKE-ICE-002 — Operate and Recover a High-Commit-Rate Iceberg Table

[Back to question](../questions/03-apache-iceberg-engineering.md#q-lake-ice-002)

### 1. Diagnose before scheduling maintenance

The symptoms have several possible causes:

- Many small data files increase file-open, task-scheduling, and metadata costs.
- Frequent commits create snapshots, manifests, manifest lists, and metadata versions.
- Delete files can increase read-time reconciliation work.
- A poor partition spec or write distribution can prevent effective pruning.
- Concurrent ingestion and maintenance can cause commit conflicts or repeated rewrites.

First establish whether the latency increase is in planning, object-store reads, task execution, or result processing. Compare query planning time, files considered versus selected, bytes scanned, task count, file-size distribution, manifest count, snapshot growth, and delete-file counts. A table can have modest bytes but a large planning burden.

### 2. Understand the maintenance operations

| Operation | What it changes | What it does not do |
|---|---|---|
| Rewrite data files / compaction | Rewrites selected live data files into a more efficient layout and commits replacement files | Does not automatically define snapshot retention or clean every orphan |
| Rewrite manifests | Reorganizes manifest metadata to improve planning and pruning | Does not rewrite the table's row data |
| Expire snapshots | Removes eligible old snapshots and files no longer needed by retained snapshots | Does not remove files still referenced by a retained snapshot |
| Metadata cleanup | Removes old metadata versions according to supported properties/policies | Is not a substitute for snapshot expiration |
| Remove orphan files | Deletes old files not referenced by table metadata | Cannot safely identify files still being written or files whose paths are misidentified |

These operations have different safety conditions and should not be treated as one generic “vacuum” operation. Check the deployed engine's procedure names, parameters, defaults, and support before using example SQL from another release.

### 3. Use metadata evidence

Where supported by the engine, inspect Iceberg metadata tables. Example Spark SQL:

~~~sql
SELECT
    file_path,
    file_size_in_bytes,
    record_count,
    partition
FROM prod_catalog.analytics.events.files
ORDER BY file_size_in_bytes ASC
LIMIT 100;
~~~

The exact catalog qualification and metadata-table syntax vary by engine. Use this as an illustrative query, not a portable SQL guarantee.

Useful measurements include:
- File count and file-size percentiles, not only average file size.
- Files per partition/spec and records per file.
- Manifest count, size, and files represented.
- Snapshot count and commit frequency.
- Delete-file count and the ratio of deleted rows to live rows.
- Query-level files considered, files selected, bytes scanned, and planning duration.

A large number of tiny files often points to too many concurrent writers, too-frequent micro-batch commits, low input volume per task, or output partition cardinality that is too high. Compaction can improve the existing layout, but it does not correct a writer that continues generating the same bad layout.

### 4. Choose compaction scope and target size

Use file-size distribution and query patterns to choose a rewrite strategy. The target file size is a trade-off:

- Larger files reduce file-open and metadata overhead.
- Smaller files can improve parallelism for selective queries and reduce the amount of data touched by some updates.
- Very large files can reduce scheduling parallelism and make selective rewrites expensive.
- The appropriate size depends on row width, compression, engine task sizing, object-store throughput, concurrency, and common query patterns.

Start with the partitions or file groups shown by metadata and query evidence. Limit concurrency and rewrite scope so maintenance does not overwhelm ingestion or compete for the same files. Re-measure planning time, bytes scanned, task distribution, and rewrite cost after the operation.

Compaction is not automatically a data-clustering strategy. Bin-pack compaction primarily targets file sizing; sorting or other rewrite strategies change row organization and should be justified by measured predicates and supported options.

### 5. Snapshot expiration and orphan cleanup are different

Every successful table change creates a snapshot. Retained snapshots support time travel and rollback. Expiring snapshots removes old snapshot references and can make files that are no longer referenced by any retained snapshot eligible for deletion. Once a snapshot is expired, it is no longer available for time travel through that table history.

Orphan files are files in the table location that are not referenced by table metadata. They can be left behind by failed writes or interrupted maintenance. A cleanup job may list candidate files and delete those older than a configured cutoff.

The danger is an in-progress writer: it may have created data or metadata files but not yet committed the snapshot that references them. If cleanup considers those files orphaned too early, it can delete files the writer still needs. The retention cutoff must exceed the maximum realistic write/commit duration and account for delayed or paused jobs, retries, clock skew, and operational recovery windows. Use dry-run/candidate inspection where available and coordinate cleanup with active writers.

Also validate path equivalence. Object-store URI scheme, endpoint, authority, and prefix differences can cause a file to appear unreferenced if metadata paths and storage listings are compared inconsistently.

### 6. Set retention as a recovery policy

Do not choose retention from storage-cost pressure alone. Define:

- Business rollback window.
- Required time-travel query window.
- Source replay/backfill capability.
- Regulatory or audit requirements.
- Maximum duration of active readers and writers.
- Snapshot/commit rate and resulting metadata growth.
- Disaster recovery and catalog-recovery procedures.

Retain snapshots long enough for the agreed recovery window and keep the last required number of snapshots where supported. Test the policy in a non-production table: verify which snapshots remain queryable, which files become eligible for deletion, and whether downstream readers or jobs can finish safely.

Time travel is not a backup by itself. If all required snapshots and their unique data files are expired and deleted, the table cannot simply query those historical states again. Maintain independent source retention, backups, or replicated data when the recovery objective requires it.

### 7. Handle compaction conflicts

A compaction job reads a set of files and proposes replacements. Meanwhile, a CDC writer may update or remove overlapping files. At commit time, the rewrite must validate that the files it intends to replace are still valid members of the current table state.

On conflict:

1. Capture the exception, base snapshot, current snapshot, operation type, and affected file/partition scope.
2. Determine whether the conflicting commit changed files selected by the rewrite or whether a broader validation rule rejected it.
3. Do not retry indefinitely with the same stale plan.
4. Retry with a fresh table state only when the operation's validation and retry semantics allow it.
5. Narrow the rewrite predicate or schedule maintenance away from hot CDC partitions if conflicts recur.
6. Limit concurrent file-group rewrites and monitor commit retry/failure rates.

Do not weaken isolation or change table properties simply to suppress an error. Any isolation change must be justified against the correctness requirement of the specific UPDATE, DELETE, or MERGE workload and verified for the deployed Iceberg/engine version.

### 8. Control streaming commit frequency

A one-minute commit interval may be required for latency, but it has a metadata and small-file cost. Measure the actual end-to-end freshness objective and choose the longest trigger interval that meets it with operational margin. Increase rows per micro-batch where possible, avoid excessive concurrent output tasks, and control the number of output files per batch.

For low-volume sources, coalescing output can reduce tiny files, but do not blindly force one partition: it may create a serial bottleneck. Tune based on bytes per batch, output partitioning, task duration, and target file size. If the platform supports fast append modes that defer manifest compaction, understand the additional maintenance burden before enabling them.

### 9. Recovery after accidental snapshot expiration

First stop further cleanup and preserve the current table metadata, object-store inventory, catalog state, and logs. Determine whether the required historical snapshot is still referenced by another branch/tag/reference, retained metadata file, backup, replica, or independent copy. If its data files still exist but the snapshot metadata was removed, recovery may require a carefully controlled metadata/catalog restoration procedure; do not invent a snapshot by editing JSON casually.

If the snapshot and unique data files have both been deleted, Iceberg cannot reconstruct the historical state from the table alone. Recover from retained source data, an independent backup, a replicated table, or a separately preserved export. Validate the recovered table with row counts, key-level reconciliation, and business aggregates before repointing consumers.

A catalog rollback is not equivalent to restoring deleted object-store files. Metadata and referenced data must both be available and mutually consistent.

### 10. Operational dashboard and runbook

Track at least:

| Area | Indicators | Response |
|---|---|---|
| Commit health | Commit latency, retry/conflict count, failed commits, last successful snapshot | Investigate repeated conflicts; stop unsafe retry loops |
| Freshness | Source watermark/offset, latest committed snapshot time, end-to-end lag | Alert when business freshness objective is breached |
| File layout | File count, size percentiles, files per partition, delete-file counts | Plan targeted compaction when evidence shows degradation |
| Metadata | Snapshot count, manifest count/size, metadata growth, planning time | Review commit frequency and manifest/snapshot maintenance |
| Query efficiency | Files considered/selected, bytes scanned, planning versus execution time | Diagnose pruning, metadata, and data-layout issues separately |
| Cleanup safety | Active writer age, orphan candidates, expiration cutoff, last dry-run | Block cleanup when active jobs exceed safe duration or candidates are unexpected |
| Correctness | Source-to-target counts, duplicate keys, stale events, reconciliation deltas | Quarantine or stop publication when invariants fail |

A runbook should record the table identifier, catalog, location, format version, engine/library versions, active writers, current snapshot ID, last known good snapshot, retention policy, and the exact maintenance command/parameters. Require a dry run or candidate review for destructive cleanup where supported. Keep a rollback/recovery plan and an owner for each action.

### 11. Challenge prompt answers

1. **Failed task leaves unreferenced files:** Do not infer orphan status from age or a failed job message alone. Confirm the job and all retries are terminal; inspect current and retained table metadata, manifests, snapshots, and any active writer leases/operations; compare exact normalized object paths; verify the candidate is not referenced by another retained snapshot or table. Run the supported orphan-file procedure in dry-run mode where available, review candidates, and use a conservative age threshold longer than the maximum write duration. Delete only after the evidence and retention policy agree.
2. **One-hour orphan retention:** A writer can spend longer than an hour creating files, retrying, or waiting to commit. During that time, those files are not yet referenced by committed table metadata and can look orphaned. Cleanup may delete them before the writer publishes its snapshot, causing commit failure or data loss. The threshold must be based on the maximum credible in-flight operation duration plus recovery margin, not an arbitrary storage-cost target.

### 12. Evaluation signals

- **Weak:** Treats compaction, snapshot expiration, and orphan cleanup as interchangeable; proposes deleting old files based only on age.
- **Competent:** Explains the main maintenance operations and recognizes that snapshot retention protects time travel.
- **Strong:** Uses metadata/query evidence, scopes rewrites, accounts for active writers, and defines a retention policy from recovery requirements.
- **Exceptional:** Designs a measurable maintenance control loop, handles ambiguous commits and path mismatches, separates table metadata recovery from data backup, and can explain when maintenance must be paused to protect correctness.

### 13. References

- [Apache Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
- [Apache Iceberg Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
- [Apache Iceberg Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
- [Apache Iceberg table specification](https://iceberg.apache.org/spec/)
- [Apache Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)

