# AWS Data Lake, Catalog and Query Engineering — Detailed Interview Answers

This file contains the detailed interviewer answers and follow-up answers for aws data lake, catalog and query engineering. Candidate-facing prompts are in [AWS Data Lake, Catalog and Query Engineering — Interview Questions](../questions/data-lake-catalog-questions.md).

---

<a id="q-aws-lake-001"></a>

## Q-AWS-LAKE-001 — Design a Governed S3 Data Lake for Athena and Redshift Consumers

[Back to question](../questions/data-lake-catalog-questions.md#q-aws-lake-001)

### 1. Separate storage, metadata, query, and governance

- **Amazon S3** stores the actual objects: Parquet files, manifests, table metadata, and other data assets. It is not itself a relational catalog or SQL query engine.
- **AWS Glue Data Catalog** stores metadata such as databases, tables, columns, partition information, and locations. It does not contain the Parquet rows themselves.
- **Amazon Athena** is a serverless query service that reads supported data sources and table metadata and charges based on the pricing model/workgroup configuration. For scan-based queries, bytes scanned are a key cost and performance factor.
- **Amazon Redshift Spectrum** lets Redshift query supported external data in S3 using external schemas/catalog metadata. It complements Redshift-managed tables; it does not turn S3 files into local Redshift storage.
- **AWS Lake Formation** provides a data-lake permissions layer integrated with the Glue Data Catalog and supported query/consumption services. It complements IAM and S3 authorization; it does not remove the need to configure the service role, trust relationships, KMS permissions, and supported integration correctly.

The catalog is a shared metadata contract, not a copy of the dataset. A table can exist in the catalog while its S3 location is missing, incomplete, or inaccessible. Conversely, objects can exist in S3 without a corresponding catalog table.

### 2. Prefer explicit schema and deployment for curated contracts

A crawler samples or inspects data and infers metadata. It can be useful for discovery and exploratory raw zones, but inference can change when files contain mixed types, optional columns, inconsistent casing, or unexpected partitions.

For curated datasets:
- Define the schema and table properties as version-controlled infrastructure or deployment artifacts.
- Validate incoming files against the expected contract before publication.
- Decide whether additive columns are accepted, breaking type changes are rejected, and malformed records are quarantined.
- Keep catalog updates coordinated with data publication so readers do not see metadata pointing to incomplete data.
- Use crawlers selectively for discovery or controlled raw-zone registration, not as the only schema-governance mechanism.

A catalog table definition does not validate every file at write time. Data-quality checks belong in the producing pipeline.

### 3. Partitioning and Athena scan cost

Partition columns should reflect common selective predicates and manageable cardinality. A date or coarse region partition can help; partitioning by user ID or another high-cardinality field can create huge metadata and small-file overhead.

Athena partition projection can avoid maintaining large explicit partition lists in the catalog for predictable partition layouts. The table properties describe the projected values and S3 location template. This can reduce partition metadata management and avoid frequent partition registration. It is not automatically faster: projected ranges must be bounded and accurate, and queries that do not filter projected columns can cause Athena to consider a very large number of locations.

For ordinary catalog partitions, ensure newly published partitions are registered or use a supported partition-discovery strategy. Do not assume that creating an S3 directory automatically updates Glue Catalog metadata.

### 4. Parquet and file-layout diagnosis

Columnar formats such as Parquet allow readers to skip unneeded columns and, when statistics and predicates permit, skip row groups or pages. These optimizations are weakened by:
- Selecting every column.
- Applying non-pushdown-compatible functions to filter columns.
- Casting or wrapping partition columns in ways that prevent partition pruning.
- Poorly distributed data or missing statistics.
- Very small files that increase planning and request overhead.
- Oversized files or partitions that reduce parallelism and increase task duration.

Inspect Athena query execution details, bytes scanned, planning time, output rows, and the generated plan where available. Compare the query's intended partition filters with the actual scanned partitions. Verify file sizes and schema consistency, not only SQL syntax.

### 5. Choose the right transformation path

Use Athena for interactive SQL, exploration, targeted transformations, and supported CTAS/UNLOAD workflows when their execution and output semantics fit the requirement. Use Glue/Spark when the workload needs distributed transformations, complex joins, custom libraries, larger multi-stage processing, or a controlled pipeline with richer validation. Avoid repeatedly scanning raw history for a curated result that should be materialized and incrementally maintained.

CTAS creates a table from a query result in a supported format/location; UNLOAD writes query results to S3 in supported formats. Neither should be treated as a universal transaction protocol for publishing a multi-table data product. Define overwrite/append behavior, output locations, catalog updates, validation, and retry semantics.

### 6. Redshift Spectrum boundaries

Redshift Spectrum uses external schemas and catalog metadata to expose external tables to Redshift queries. External scans occur against S3 data; joins, aggregations, and other plan operations may be distributed between Spectrum and Redshift depending on the plan and capabilities.

For diagnosis:
- Inspect the Redshift query plan and relevant external scan steps.
- Check S3 file format, compression, file count/size, partition pruning, and data skew.
- Avoid assuming all SQL work is pushed into the external scan.
- Compare the workload with loading frequently reused, performance-critical data into Redshift-managed tables.
- Verify catalog permissions and the IAM role used by the Redshift integration.

### 7. Lake Formation and layered authorization

Lake Formation can centralize data-lake permissions such as database/table/column access and supported row/cell-level filters for integrated services. The effective access path still involves service identity, IAM permissions, Lake Formation grants, S3 access configuration, and KMS permissions where encryption is used.

A good design:
- Separates producer and consumer roles.
- Grants only required catalog and data permissions.
- Uses column/row filters when the supported query path and governance requirements justify them.
- Avoids broad S3 access that bypasses the intended governed access path.
- Tests access using the actual consumer role and query service, not only an administrator identity.
- Audits both metadata permissions and direct object access paths.

Do not assume Lake Formation automatically governs every arbitrary S3 client or every engine integration. Validate the exact service, credential-vending or access mode, and supported feature set.

### 8. Iceberg versus plain external Parquet tables

A plain external Parquet table commonly relies on catalog schema and partition metadata to describe files. Iceberg adds table metadata, snapshots, manifests, and a commit protocol that enables features such as atomic table-level metadata changes, schema/partition evolution, and row-level operations supported by the engine.

Do not infer that every feature is available in every Athena engine version, Glue runtime, or Redshift integration. Validate the exact table format version, catalog integration, engine version, write support, maintenance behavior, and concurrency model. Multiple engines writing the same table require a supported interoperability and commit protocol.

### 9. Common failure scenarios

- **Catalog table exists but query returns no rows:** verify location, partition registration/projection, file format, schema, permissions, and whether objects were actually committed.
- **Query scans too much data:** inspect partition filters, projected partition ranges, selected columns, pushdown, file sizes, and actual query statistics.
- **Duplicate rows appear:** check overlapping partition paths, retry/append behavior, duplicate source files, and whether the table's publication process exposes multiple attempts.
- **Schema changes break consumers:** inspect catalog schema versus file schemas, type widening/narrowing, crawler changes, and engine compatibility.
- **One team can query another team's data:** inspect Lake Formation grants, IAM role permissions, S3 bucket policies, KMS policies, and alternate direct-access paths.

### 10. Evaluation signals

- **Weak:** Says Glue Catalog stores the data, assumes crawlers are a schema contract, or treats Lake Formation as a replacement for IAM.
- **Competent:** Distinguishes S3, catalog, query engine, and basic table/partition metadata.
- **Strong:** Explains partition projection, Parquet pruning, catalog deployment, Spectrum boundaries, and layered permissions.
- **Exceptional:** Designs repeatable schema promotion, governed access tests, cost diagnostics, and interoperable table-format commits while checking engine-specific support.

### References

- [AWS Glue Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/catalog-and-crawler.html)
- [Athena partition projection](https://docs.aws.amazon.com/athena/latest/ug/partition-projection.html)
- [Athena performance tuning](https://docs.aws.amazon.com/athena/latest/ug/performance-tuning.html)
- [Lake Formation permissions](https://docs.aws.amazon.com/lake-formation/latest/dg/lf-permissions-reference.html)
- [Redshift Spectrum](https://docs.aws.amazon.com/redshift/latest/dg/c-using-spectrum.html)

---

## Progressive follow-up answers

These answers follow the numbering in the [AWS data lake question](../questions/03-aws-data-lake-catalog-and-query-engineering.md).

<a id="q-aws-lake-001-follow-ups"></a>

### Q-AWS-LAKE-001 — Follow-up answers

1. **Glue Data Catalog:** It stores metadata such as databases, table definitions, schemas, partition metadata, and related catalog objects. It does not store the underlying Parquet bytes; those remain in S3. A table's location and schema describe how engines interpret the objects.
2. **Crawler versus explicit deployment:** Crawlers infer schema/partitions from observed files and are useful for exploration or controlled discovery. Inference can change when new files contain different types, fields, or naming patterns, making a curated contract unstable. Prefer version-controlled explicit schemas and deployment for production datasets; use crawlers where discovery is intended and changes are reviewed.
3. **Partition pruning, projection, file size:** Partition pruning limits reads to matching partition locations. Partition projection lets Athena derive partition values/locations from configured rules without registering every partition, useful for predictable high-volume partition layouts. It shifts responsibility to correct projection properties and can cause queries to enumerate large ranges or nonexistent locations if predicates are broad. File sizing affects planning, parallelism, and request overhead; compact small files without creating oversized objects.
4. **Parquet pruning:** Columnar layout allows readers to skip unselected columns; row-group statistics and predicate pushdown can skip data blocks. Poor sort/locality, unsupported casts/functions, missing statistics, incompatible types, or predicates that do not align with stored values can reduce effectiveness. Check actual scanned bytes and plan/profile.
5. **CTAS, UNLOAD, Spark/Glue:** CTAS creates a query result as a new table, useful for materializing curated subsets/aggregates. UNLOAD writes query results to S3 for downstream interchange/export. Spark/Glue is preferable for complex transformations, large-scale joins/stateful logic, custom validation, or repeatable ETL pipelines. Avoid repeatedly scanning raw data for the same transformation.
6. **Redshift Spectrum:** Redshift uses an external schema/catalog integration to discover table metadata and reads external data from S3 through Spectrum. Redshift handles query planning and combines external and local data; the external scan layer performs S3 reads. Workload limits, pushdown, file format, partitioning, and permissions affect performance.
7. **Lake Formation beyond IAM/S3:** Lake Formation centralizes data-lake permissions and can grant database/table/column/row/cell-level access for integrated engines. IAM still controls API/service actions and the execution role; S3 bucket/KMS policies still govern underlying object/key access. The effective path must authorize both catalog/data permissions and underlying access; direct S3 access can bypass intended governed query paths if not controlled.
8. **Least privilege:** Register governed locations, grant only required databases/tables/columns/filters to named principals or LF-tags, and use separate roles for ingestion versus analyst query. Test as each consumer identity. Prevent broad direct S3/KMS access from bypassing Lake Formation controls; use supported credential-vending/integration patterns.
9. **Iceberg versus plain Parquet:** Iceberg adds snapshots, atomic metadata commits, schema/partition evolution, and row-level delete/update semantics depending on engine support. Validate each engine's read/write version, catalog integration, format version, delete-file support, locking/commit behavior, and feature subset. A Parquet reader is not automatically an Iceberg-aware table reader.
10. **Diagnose scans/duplicates/stale partitions:** Inspect Athena query stats/EXPLAIN, bytes scanned, partition predicates/projection, file count/size, Parquet schema/statistics, and duplicate-producing joins. Compare S3 inventory/manifest with catalog partitions and table metadata; repair/add partitions or deploy catalog changes explicitly. For Iceberg, inspect snapshot/metadata state rather than running MSCK REPAIR as if it were a plain Hive table.
11. **Safe catalog deployment:** Store schema/table definitions and partition transforms in version control; promote through environment-specific parameters and CI roles. Apply additive/backward-compatible changes first, validate consumers, and use controlled partition registration or Iceberg metadata commits. Run drift checks comparing expected schema/location/properties with catalog state; do not let an ad hoc crawler silently publish breaking changes.



---

<!-- Consolidated from 05-aws-cloud/answers/03-step-functions-lambda-etl-orchestration-answers.md; original answer content retained. -->

# AWS Step Functions and Lambda for ETL Orchestration — Detailed Interview Answers
