# Snowflake Architecture, Ingestion, and CDC — Interview Questions

<a id="q-sf-arch-001"></a>

## Q-SF-ARCH-001 — Explain Snowflake Query Execution and Micro-Partition Pruning

**Difficulty:** Advanced  
**Category:** Architecture and performance  
**Question type:** Conceptual + troubleshooting

**Primary question**

Explain how Snowflake stores table data in micro-partitions and how metadata enables partition pruning. A query scans far more data than expected. How would you diagnose and improve it?

**Follow-ups**

1. What information in the query profile indicates pruning effectiveness?
2. How does EXPLAIN differ from the actual Query Profile? What can each tell you before and after execution?
3. Which operator-level statistics would you inspect for scan volume, join cardinality, spill, and expensive steps?
2. What is the role of clustering, and when can reclustering cost more than it saves?
3. How do selective predicates and data layout interact?
4. How would you distinguish poor pruning from warehouse resource contention?
5. Why is an index-based mental model misleading in Snowflake?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-arch-001)

<a id="q-sf-ing-001"></a>

## Q-SF-ING-001 — Ingest Billions of Rows from Snowflake to Oracle

**Difficulty:** Senior  
**Category:** High-volume ingestion and resource management  
**Question type:** Scenario + architecture

**Primary question**

A metadata-driven PySpark ingestion framework must move more than five billion records from Snowflake to Oracle. You own the ingestion framework, not the database administration of either platform. How would you design the extraction and load strategy, control resource usage, and gather only the information needed from the application/database teams?

**Follow-ups**

1. How do you estimate source volume, row width, and transfer throughput?
2. How would you choose parallelism and partition boundaries without overwhelming Oracle?
3. What role do Snowflake warehouse sizing, JDBC fetch size, Spark partitions, and Oracle batch size play?
4. How would you avoid asking for broad administrator access when the framework only needs workload constraints?
5. How do you handle restart, duplicate prevention, partial target commits, and reconciliation?
6. What metrics would cause you to throttle or stop the load?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-ing-001)

<a id="q-sf-cdc-001"></a>

## Q-SF-CDC-001 — Design CDC with Streams, Tasks, and MERGE

**Difficulty:** Senior  
**Category:** Change data capture  
**Question type:** Design + SQL

**Primary question**

Design an incremental pipeline in Snowflake that captures inserts, updates, and deletes from a source table and applies them to a target table. Explain how Streams, Tasks, and MERGE fit together, including what happens on task failure and replay.

**Follow-ups**

1. What does a Stream represent, and how does its offset advance?
2. What happens when a transaction consumes stream data but the target MERGE fails?
3. How are UPDATE records represented in a standard stream, and how do METADATA$ACTION and METADATA$ISUPDATE affect delete handling?
4. How would you prove replay safety when a task or client fails around commit?
3. How do you handle delete records and update ordering?
4. What are the implications of multiple consumers?
5. When would you use append-only streams or another CDC source?
6. How would you reconcile target state with source state?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-cdc-001)

<a id="q-sf-sem-001"></a>

## Q-SF-SEM-001 — Query Semi-Structured JSON Data

**Difficulty:** Advanced  
**Category:** Semi-structured data  
**Question type:** SQL + data modeling

**Primary question**

A VARIANT column contains nested JSON with optional fields and arrays. Show how you would inspect, flatten, type-cast, validate, and query the data without assuming every record has the same structure.

**Follow-ups**

1. How would you load and query JSON, Avro, and Parquet, and when would you retain raw records in VARIANT versus project typed columns?
2. What is the difference between a missing path and an explicit JSON null?
2. How does FLATTEN change row cardinality?
3. How do you avoid accidental row multiplication when flattening multiple arrays?
4. When should frequently queried fields be projected into typed columns?
5. How would you detect schema drift?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-sem-001)

<a id="q-sf-ops-001"></a>

## Q-SF-OPS-001 — Investigate a Slow or Expensive Snowflake Query

**Difficulty:** Senior  
**Category:** Query profile and cost  
**Question type:** Troubleshooting

**Primary question**

A query became slower and more expensive after a data-volume increase. Walk through how you would use Query Profile and workload history to determine whether the issue is pruning, join explosion, spilling, warehouse sizing, concurrency, or a changed query plan.

**Follow-ups**

1. What evidence distinguishes local/remote spill from scan volume?
2. When should you scale up versus scale out?
3. How do multi-cluster warehouses address concurrency, and what do they not fix?
4. How do you quantify the cost/performance trade-off?
5. How do you prove a tuning change improved the workload rather than just moving the cost?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-ops-001)


<a id="q-sf-proc-001"></a>

## Q-SF-PROC-001 — Design and Choose Snowflake Stored Procedures

**Difficulty:** Senior  
**Category:** Procedural SQL, platform extensibility, security, and transactions  
**Question type:** Comparative design + implementation

**Primary question**

You need to implement reusable operational logic in Snowflake: validate a batch, apply transformations, write audit information, and return a structured status. How would you choose between Snowflake Scripting, JavaScript, Python, Java, or Scala stored procedures? Explain execution rights, transaction boundaries, error handling, testing, and when a stored procedure is the wrong abstraction.

**Progressive follow-ups**

1. Is JavaScript the only language available for Snowflake stored procedures? Compare the supported handler languages and their practical trade-offs.
2. When would you choose a SQL UDF, stored procedure, task, Snowpark code, or an external orchestration service?
3. Explain owner's rights versus caller's rights. How can a procedure become a privilege-escalation boundary if designed carelessly?
4. Can a transaction begin outside a procedure and be committed inside it? What happens with nested procedure calls and scoped transactions?
5. How would you bind values safely when constructing dynamic SQL? Why are identifiers a separate problem?
6. How would you test success, SQL errors, rollback, privilege failures, and concurrent invocations?
7. A procedure performs a long loop and executes one SQL statement per row. How would you redesign it?

**Answer:** [Read the detailed answer](../answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-proc-001)
