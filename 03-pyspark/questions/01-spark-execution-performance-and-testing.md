# Spark Execution, Performance, and Testing — Interview Questions

## Q-SPARK-ARCH-001 — Explain a Spark Job from Action to Tasks

**Difficulty:** Advanced  
**Category:** Spark execution model  
**Question type:** Conceptual + troubleshooting

**Primary question**

A PySpark application reads a Parquet dataset, filters rows, joins another dataset, groups by a key, and writes output. Walk through what happens from the moment an action is called until tasks execute. Explain the roles of the driver, executors, DAG scheduler, task scheduler, stages, and partitions.

**Follow-ups**

1. Which operations are lazy and which trigger execution?
2. What creates a stage boundary?
3. What is the difference between a partition, task, stage, and job?
4. How would you use the Spark UI to identify the slowest stage?
5. What changes when the join requires a shuffle?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-arch-001)

## Q-SPARK-PERF-001 — Diagnose a Slow Join and Data Skew

**Difficulty:** Senior  
**Category:** Performance engineering  
**Question type:** Scenario + optimization

**Primary question**

A PySpark join on a large fact dataset and a smaller dimension dataset runs much longer than expected. One task takes far longer than all others. Explain how you would diagnose the issue and choose between broadcast hash join, sort-merge join, repartitioning, skew handling, and Adaptive Query Execution.

**Follow-ups**

1. How do you distinguish data skew from insufficient cluster capacity?
2. What does a shuffle do, and why is it expensive?
3. When is broadcasting unsafe even if the dimension is small on disk?
4. How can AQE split skewed partitions or change a join strategy?
5. Why can increasing the number of partitions make a job slower?
6. Which Spark UI metrics would you inspect?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-perf-001)

## Q-SPARK-PERF-002 — Partition Sizing and Small Files

**Difficulty:** Senior  
**Category:** File layout and resource management  
**Question type:** Design + troubleshooting

**Primary question**

A Spark pipeline writes millions of small Parquet files to object storage. Explain why this is problematic and how you would control output partitioning and file sizes without creating a single oversized task or stranding data in too few partitions.

**Follow-ups**

1. Explain the difference between `repartition` and `coalesce`.
2. What does `partitionBy` do during a write, and why can high-cardinality columns be dangerous?
3. How do file sizes affect listing, planning, metadata, and downstream scans?
4. Why is a fixed number of output partitions not universally correct?
5. How do table formats such as Iceberg address file maintenance, and what do they not solve automatically?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-perf-002)

## Q-SPARK-TEST-001 — Unit Testing PySpark Transformations

**Difficulty:** Advanced  
**Category:** Testing distributed data transformations  
**Question type:** Practical test design

**Primary question**

You have a PySpark transformation that joins two DataFrames, applies business rules, handles NULL values, and deduplicates records. How would you test it reliably and efficiently?

**Follow-ups**

1. How do you create deterministic input DataFrames and schemas?
2. Why should tests compare schemas as well as rows?
3. How do you test duplicate keys, NULLs, empty inputs, and ordering?
4. How do you separate pure transformation tests from Spark integration tests?
5. What makes collecting a large DataFrame to the driver dangerous in tests?
6. How do you test behavior that depends on partitioning or shuffle?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-test-001)

## Q-SPARK-SQL-001 — Window Functions and Distributed Execution

**Difficulty:** Advanced  
**Category:** Spark SQL  
**Question type:** Implementation + performance

**Primary question**

A pipeline uses `row_number()` over a window partitioned by customer ID and ordered by update timestamp to retain the latest record. Explain the logical result and the physical work Spark may need to perform.

**Follow-ups**

1. Why can a window operation cause a shuffle and sort?
2. What happens if one customer has a disproportionate number of records?
3. How do you make tie-breaking deterministic?
4. Could an aggregate-plus-join be better? What correctness traps arise?
5. How would you inspect the physical plan?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-sql-001)
