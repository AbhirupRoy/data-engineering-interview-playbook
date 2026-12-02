# Hive Data Warehouse Engineering — Interview Questions

<a id="q-sql-hive-001"></a>

## Q-SQL-HIVE-001 — Design a Large Hive Table for Analytical Workloads

**Difficulty:** Senior  
**Category:** Hive data modeling and storage  
**Question type:** Design + trade-offs

**Primary question**

You must store several years of event data in Hive. Analysts filter by event date, customer segment, and region; some queries aggregate by customer, while others scan broad date ranges. Design the table schema, data types, partitioning, file format, compression, and any use of bucketing.

Explain how you would validate the design with representative queries and statistics.

**Progressive follow-ups**

1. Which columns should be partitions and why? What is the risk of high-cardinality partitioning?
2. When would bucketing help, and what must be true about the workload and engine behavior for it to be useful?
3. Compare ORC and Parquet for Hive workloads. What determines the choice?
4. How do file size and small-file counts affect planning and execution?
5. Why do table and column statistics matter to the optimizer?
6. What is the difference between managed and external tables, and what lifecycle implications follow?
7. How would you evolve the schema without breaking historical partitions?
8. How do you enforce access controls and audit access to sensitive columns?

**Answer:** [Read the detailed answer](../answers/02-hive-data-warehouse-answers.md#q-sql-hive-001)

<a id="q-sql-hive-002"></a>

## Q-SQL-HIVE-002 — Diagnose a Hive Query Running Through MapReduce Instead of Tez

**Difficulty:** Senior  
**Category:** Hive execution and troubleshooting  
**Question type:** Incident diagnosis

**Primary question**

A Hive query that previously completed quickly now runs slowly. The team notices it is using a different execution engine or plan, and another query scans far more data than expected. Explain how you would diagnose the execution path, optimizer decisions, statistics, partition pruning, and resource contention.

**Progressive follow-ups**

1. What are the high-level differences between MapReduce and Tez execution?
2. Which Hive configuration controls the execution engine, and how would you verify the effective session setting?
3. How can stale or missing statistics lead to poor join order or reducer sizing?
4. What evidence would you collect from EXPLAIN and runtime counters?
5. How would you distinguish a plan problem from queue/resource contention?
6. A Tez DAG fails intermittently. How would you distinguish task-level data problems, skew, container/resource failures, and transient infrastructure errors before changing the query?
7. How would you secure sensitive Hive data using platform authorization, least-privilege roles, audit logging, and column-level controls? Why are filesystem permissions alone insufficient?

**Answer:** [Read the detailed answer](../answers/02-hive-data-warehouse-answers.md#q-sql-hive-002)
