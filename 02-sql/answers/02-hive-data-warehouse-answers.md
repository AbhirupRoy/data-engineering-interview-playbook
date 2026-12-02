# Hive Data Warehouse Engineering — Detailed Answers

<a id="q-sql-hive-001"></a>

## Q-SQL-HIVE-001 — Design a Large Hive Table for Analytical Workloads

[Back to question](../questions/02-hive-data-warehouse.md#q-sql-hive-001)

### 1. Start from access patterns

Choose partitions from common selective filters and retention boundaries, not from every column that appears in a query. A date or month partition is often useful for event data. Region may be a partition only if its cardinality and data distribution are suitable and queries commonly filter it. A high-cardinality customer ID partition often creates excessive directories and small files.

Partitioning is a physical layout choice with write, metadata, and operational costs. Validate with actual query patterns and partition-size distribution.

### 2. Data types and file format

An illustrative external-table definition is:

~~~sql
CREATE EXTERNAL TABLE analytics.events (
  event_id       STRING,
  customer_id    BIGINT,
  event_ts       TIMESTAMP,
  customer_segment STRING,
  region         STRING,
  event_type     STRING,
  amount         DECIMAL(18,2)
)
PARTITIONED BY (event_date DATE)
CLUSTERED BY (customer_id) INTO 64 BUCKETS
STORED AS ORC
LOCATION 's3a://example-warehouse/analytics/events'
TBLPROPERTIES ('orc.compress'='ZLIB');
~~~

This illustrates the separation between data columns and a date partition column. The bucket count and bucket key are workload-dependent examples, not recommended defaults. Confirm that the deployed Hive version, table format, writer, and query engine preserve and exploit bucketing as expected. For object storage, also validate the configured filesystem connector and table lifecycle behavior before using external-table DDL.

Use appropriate typed columns: date/timestamp for temporal values, decimal with justified precision/scale for financial values, integer types for counts/IDs where range permits, and strings for genuinely textual attributes. Avoid storing every field as STRING and relying on every query to cast it.

ORC and Parquet are both columnar formats supporting compression and column-oriented reads. ORC has strong Hive ecosystem integration and indexes/statistics features; Parquet has broad interoperability across Spark and other engines. The best choice depends on reader/writer compatibility, workload, and operational standards. Benchmark representative scans, filters, and writes.

### 3. Bucketing

Bucketing hashes rows into a fixed number of buckets based on selected columns. It may help certain joins or sampling patterns when compatible tables use aligned bucketing and the engine recognizes and exploits it. Do not assume every Hive/Spark version or query automatically avoids a shuffle because tables are bucketed. Verify the plan and runtime behavior.

### 4. Statistics and file sizing

For a supported Hive deployment, statistics collection may look like:

~~~sql
ANALYZE TABLE analytics.events COMPUTE STATISTICS;
ANALYZE TABLE analytics.events COMPUTE STATISTICS FOR COLUMNS;
EXPLAIN FORMATTED
SELECT region, SUM(amount)
FROM analytics.events
WHERE event_date >= DATE '2026-01-01'
  AND event_date <  DATE '2026-02-01'
GROUP BY region;
~~~

Check the exact ANALYZE and EXPLAIN syntax supported by the deployed Hive release. Partitioned tables may need partition-scoped statistics collection, especially after incremental loads. Statistics collection is useful only when the optimizer can consume current and relevant statistics.

Table and column statistics help the optimizer estimate row counts, selectivity, and join costs. Stale or missing stats can lead to poor join strategies and resource allocation. Collect and refresh statistics after material data changes where appropriate, and inspect the plan to confirm they are used.

Small files increase listing, metadata, task scheduling, and open/close overhead. Compaction or rewrite jobs can help but must be scheduled and measured. Avoid a single giant unsplittable compressed file that prevents parallel scan.

### 5. Managed versus external tables

A managed table's data lifecycle is generally managed by Hive; dropping it may remove underlying data depending on the catalog and configuration. An external table typically leaves data lifecycle to an external owner. Exact behavior depends on Hive version, table properties, and catalog implementation. Make ownership and deletion semantics explicit before running destructive DDL.

### 6. Schema evolution and security

Define compatibility rules for additive nullable columns, type widening, renames, and nested fields. Test readers against old and new partitions. Use platform authorization such as Ranger or the deployment's supported authorization layer, with least-privilege roles, audit logging, and masking where required. Do not assume filesystem permissions alone provide column-level governance.

### 7. Evaluation

- **Weak:** Partitions by every filter column and chooses ORC/Parquet by habit.
- **Competent:** Uses date partitioning, typed columns, columnar format, and statistics.
- **Strong:** Explains cardinality, bucketing caveats, small-file cost, schema compatibility, and measured plans.
- **Exceptional:** Uses representative workload benchmarks and includes ownership, retention, security, and schema-evolution controls.

<a id="q-sql-hive-002"></a>

## Q-SQL-HIVE-002 — Diagnose a Hive Query Running Through MapReduce Instead of Tez

[Back to question](../questions/02-hive-data-warehouse.md#q-sql-hive-002)

### 1. MapReduce versus Tez

MapReduce is a batch execution framework that materializes intermediate outputs between map and reduce phases. Tez provides a more general DAG execution model and can avoid some fixed MapReduce phase overhead by connecting vertices in a DAG. Hive can compile queries to different execution backends depending on configuration and platform support.

Do not assume Tez is always faster for every query. Input format, plan shape, cluster resources, data skew, and configuration still matter.

### 2. Verify the effective engine

In a Hive session, the setting is commonly inspected and changed with commands such as:

~~~sql
SET hive.execution.engine;
SET hive.execution.engine=tez;
EXPLAIN
SELECT region, COUNT(*)
FROM analytics.events
WHERE event_date = DATE '2026-02-01'
GROUP BY region;
~~~

The setting name and accepted values are deployment/version dependent. A session-level SET does not install Tez, create YARN capacity, or repair missing runtime dependencies. Confirm that the Tez application can launch and inspect the actual application type and logs.

Inspect the session's effective Hive configuration and query plan rather than relying on a cluster default or a configuration file that may be overridden. Confirm the Tez runtime and queue are available, and inspect application logs to see what actually launched.

### 3. Statistics and optimizer behavior

Missing or stale table/column statistics can distort cardinality estimates and lead to poor join strategy, join order, or reducer parallelism. Compare EXPLAIN output with runtime row counts and counters. Refresh statistics where appropriate, then verify that the plan changes as expected.

### 4. Diagnose scan and resource behavior

Check partition pruning, projected columns, file format, compression, input split count, small files, skewed keys, shuffle volume, task/reducer duration, failed attempts, and queue wait. Distinguish time waiting for resources from time executing tasks.

### 5. Split brain: clarify the failure domain

“Split brain” is not one Hive query tuning setting. It usually refers to two components or nodes believing they are authoritative/active at the same time, such as competing metadata or coordination services. Ask which service is affected, what leader/active-state mechanism exists, and what inconsistent writes or views were observed. A safe response depends on the specific catalog, metastore database, coordination service, and HA architecture. Do not improvise a generic Hive query fix for a control-plane consistency incident.

### 6. Evaluation

- **Weak:** Says Tez is always faster and blindly changes a config.
- **Competent:** Knows the execution engine setting and compares EXPLAIN plans.
- **Strong:** Correlates plan estimates with runtime counters, stats, skew, and queue behavior.
- **Exceptional:** Separates query execution diagnosis from HA/control-plane incidents and validates changes using controlled workloads.

---

## Progressive follow-up answers

Answers below follow the exact numbering in the [Hive question collection](../questions/02-hive-data-warehouse.md).

<a id="q-sql-hive-001-follow-ups"></a>

### Q-SQL-HIVE-001 — Follow-up answers

1. **Partition columns and cardinality:** Partition primarily on commonly filtered, reasonably low-cardinality dimensions such as event date (often day or month, based on volume and retention). Region can be considered only if cardinality and file distribution remain manageable and queries frequently filter it. Avoid customer ID partitions: high cardinality creates many directories, small files, metastore/metadata overhead, and expensive planning. Segment/region may be better as ordinary columns or clustering/bucketing candidates.
2. **When bucketing helps:** It may help joins, sampling, or data organization when tables use compatible bucket columns/counts and the deployed Hive version and execution engine actually exploit the metadata. Validate writer consistency, bucket layout, compatible joins, and the physical plan. Bucketing is not a universal guarantee of shuffle elimination.
3. **ORC versus Parquet:** ORC often has strong Hive integration and supports stripe-level indexes/statistics; Parquet has broad interoperability across Spark and other engines. Compare deployed reader/writer support, compression, predicate and column pruning, nested data, schema evolution, and representative read/write benchmarks. Neither is universally superior.
4. **File sizing:** Too many small files increase listing, metadata, task scheduling, and open/close overhead; a few very large files can reduce parallelism. Choose target sizes based on the storage system, splitability, executor/container resources, and query concurrency. Compact incrementally and measure rather than applying a universal file-size number.
5. **Statistics:** Table and column statistics provide row counts, sizes, distinct counts, and value distributions used for cardinality/selectivity estimates and join planning. Stale or absent stats can lead to poor join order, join strategy, and reducer/task sizing. Refresh relevant table/partition/column statistics after material changes and verify the plan consumes them.
6. **Managed versus external:** A managed table generally places data lifecycle under Hive/catalog management; dropping it may delete data depending on version and table properties. An external table generally leaves underlying data lifecycle to its owner. Confirm exact semantics for the deployed Hive/catalog version, location, purge/retention properties, and backup process before destructive operations.
7. **Schema evolution:** Define compatibility rules for adding nullable columns, widening types, renaming/dropping fields, and nested structures. Test old and new partitions with every supported reader; use schema-aware formats/catalog metadata and controlled migrations. Avoid changing a field's meaning or incompatible type in place; version or transform data when required.
8. **Access controls and audit:** Use the platform's authorization layer (for example, Ranger where deployed) with least-privilege roles, table/column policies, masking or row filters where supported, and centralized audit logs. Protect storage and metadata access too. Filesystem permissions alone cannot express reliable SQL column-level policy or capture the full query-user audit trail.

<a id="q-sql-hive-002-follow-ups"></a>

### Q-SQL-HIVE-002 — Follow-up answers

1. **MapReduce versus Tez:** MapReduce executes map/reduce stages with materialized intermediate boundaries; Tez represents execution as a DAG and can connect stages more flexibly, reducing some fixed job and materialization overhead. Actual performance depends on plan shape, data, resources, and deployment configuration.
2. **Execution-engine setting:** The common Hive setting is `hive.execution.engine`; inspect it in the active session with `SET hive.execution.engine;`. A configured value such as `tez` does not prove Tez is installed or launched. Confirm the actual application type, plan, YARN application, and Tez logs for the query.
3. **Stale/missing statistics:** Bad cardinality estimates can cause poor join order or join algorithm choices and inappropriate parallelism/reducer sizing. Compare estimates with runtime counters, refresh table/partition/column statistics, and check whether the new plan and runtime improve.
4. **EXPLAIN and counters:** Capture the full plan and operator/stage graph, partition and predicate pruning, scan bytes/rows, join order and strategy, estimated cardinalities, shuffle/reducer counts, spills, skew, task duration, failures, and input/output counters. Correlate plan operators with the actual application and logs.
5. **Plan versus resource contention:** A plan problem is suggested by excessive scans, bad join strategy, skew, spills, or poor operator-level work even when resources are available. Contention is suggested by queue wait, pending containers, low utilization while waiting, capacity/scheduler limits, or degradation correlated with concurrent workloads. Measure queue and execution time separately.
6. **Intermittent Tez DAG failures:** Start with the Hive query ID and Tez application/DAG ID, then identify the failed vertex and task attempts. Compare failed and successful attempts, input splits, task duration, skew, container exit diagnostics, memory/GC, disk or shuffle errors, and relevant YARN/Tez logs. A repeatable failure on the same input or partition suggests malformed data, deterministic application logic, or a problematic split; a small number of stragglers suggests skew; container kills or out-of-memory diagnostics suggest resource pressure; failures across unrelated tasks or applications may indicate transient node, network, shuffle-service, or cluster issues. Change SQL or resource settings only after correlating the evidence, and verify whether retries succeed without silently omitting data.
7. **Sensitive-data security:** Apply platform authorization such as Ranger or the supported equivalent, map users/groups to least-privilege roles, enforce table/column policies and masking where supported, and enable centralized query/access audit logs. Secure the underlying storage and metastore as defense in depth. Filesystem ACLs do not by themselves enforce SQL column-level access or provide complete user/query auditing.
