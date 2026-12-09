# Spark Execution, Performance, and Testing — Interview Questions

<a id="q-spark-arch-001"></a>

## Q-SPARK-ARCH-001 — Explain a Spark Job from Action to Tasks
**Ask it directly:** “I have a DataFrame pipeline with a filter, join, groupBy aggregation and write. Starting from the write action, trace what Spark does until executor tasks run. Draw the driver, logical/physical plans, stages, shuffle boundaries, partitions and tasks. Tell me where you would look when one stage dominates runtime.”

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

<a id="q-spark-perf-001"></a>

## Q-SPARK-PERF-001 — Diagnose a Slow Join and Data Skew
**Ask it directly:** “A 2 TB fact dataset joins a reference dataset. The job normally finishes in 25 minutes, but now takes 90 minutes and a few tasks run far longer than the rest. A teammate says to broadcast the reference table and enable AQE. Before accepting that, show me how you would prove whether this is skew, a bad join strategy, insufficient parallelism, or resource pressure—and how you would choose a safe fix.”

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
7. An executor is lost after a heartbeat timeout. How do you distinguish a slow task, long garbage collection, network instability, executor overload, and driver/cluster-manager issues?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-perf-001)

<a id="q-spark-perf-002"></a>

## Q-SPARK-PERF-002 — Partition Sizing and Small Files
**Ask it directly:** “Our Spark job produces hundreds of thousands of tiny Parquet files. Downstream queries and job planning are slowing down. Redesign the write path. Explain how you choose execution partitions, output file sizing and directory partition columns without creating a single-task bottleneck or a high-cardinality small-file problem.”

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

<a id="q-spark-test-001"></a>

## Q-SPARK-TEST-001 — Unit Testing PySpark Transformations
**Ask it directly:** “You inherit a transformation that joins two DataFrames, applies business rules, handles NULLs and deduplicates. The happy-path tests pass, but production has duplicate and boundary-value defects. Design a test strategy and show me the fixtures and assertions you would write. Explain what belongs in unit, Spark integration and end-to-end tests.”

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

<a id="q-spark-sql-001"></a>

## Q-SPARK-SQL-001 — Window Functions and Distributed Execution
**Ask it directly:** “A pipeline uses row_number over customer_id ordered by update_timestamp to keep the latest row. Explain the result when timestamps tie, the shuffle/sort work Spark performs, how skew affects it, and how you would make the selected record deterministic without inventing business precedence.”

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


<a id="q-spark-perf-003"></a>

## Q-SPARK-PERF-003 — Diagnose Python UDF Overhead and Choose the Right Expression API
**Ask it directly:** “A DataFrame transformation using several Python UDFs is much slower than a SQL expression doing the same work. Explain the JVM/Python execution boundary, how you would prove the UDF is the bottleneck, and when you would use native expressions, a regular UDF or a Pandas UDF.”

**Difficulty:** Senior  
**Category:** PySpark execution and Python/JVM boundary  
**Question type:** Performance troubleshooting

**Primary question**

A PySpark pipeline applies several Python UDFs to a large DataFrame and becomes much slower than an equivalent SQL/DataFrame expression. Explain the execution overhead, how you would prove where the time is spent, and how you would redesign the transformation.

**Follow-ups**

1. What work crosses the JVM/Python worker boundary for a regular Python UDF?
2. Why is it inaccurate to describe every UDF call as one Py4J round trip per row?
3. What do pandas UDFs and Arrow change, and what overhead remains?
4. Why should built-in Spark SQL functions be preferred when they express the same logic?
5. How would you inspect the physical plan and Spark UI?
6. When can a Python UDF still be justified?
7. What configuration controls Arrow-based conversion for toPandas/createDataFrame, and why is that not a general switch that turns pandas UDFs on?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-perf-003)

<a id="q-spark-stream-001"></a>

## Q-SPARK-STREAM-001 — Explain Exactly-Once Processing in Structured Streaming
**Ask it directly:** “The team says its Structured Streaming pipeline is exactly-once because it has a checkpoint. The sink is object storage and a driver failure can happen after files are written but before the micro-batch is recorded complete. Challenge the claim and design a replay-safe source-to-sink protocol.”

**Difficulty:** Senior  
**Category:** Streaming correctness and recovery  
**Question type:** Architecture + failure analysis

**Primary question**

A Structured Streaming job reads events from a replayable source, aggregates them, and writes to object storage. The team claims the pipeline is exactly-once because it has a checkpoint directory. Evaluate that claim. Explain the roles of source replayability, offsets, checkpointing, sink commit behavior, idempotency, and recovery after a failure.

**Follow-ups**

1. What does a Spark checkpoint record, and what does it not make transactional by itself?
2. Why can replaying a micro-batch duplicate output in a non-transactional sink?
3. What changes when the sink supports transactions or idempotent batch commits?
4. How do output modes and watermarking affect state and late events?
5. What happens if data is written but the batch completion metadata is not committed?
6. How would you design a custom sink for replay-safe writes?
7. How do you test driver failure at different points in a micro-batch?

**Answer:** [Read the detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-stream-001)

<a id="q-spark-mem-001"></a>
## Q-SPARK-MEM-001 — Diagnose Driver/Executor Memory Pressure and GC
**Ask it directly:** “A PySpark job slows as volume grows, spills heavily, spends time in GC and sometimes loses the driver or executors. Walk me through how you identify the process and memory domain that failed, connect it to a stage or operation, and fix the cause before simply increasing memory.”

**Difficulty:** Senior | **Type:** Production incident diagnosis

A PySpark batch slows down as data volume grows. Spark UI shows high executor GC time and spill; occasionally the driver or an executor is killed. Explain how to distinguish driver memory problems from executor pressure, identify GC causes, and improve the job before simply increasing memory.

**Follow-ups**
1. What Spark UI, event-log, executor-log, and physical-plan evidence would you inspect?
2. How can collect(), toPandas(), large broadcasts, and excessive task counts exhaust driver memory?
3. How do skew, large partitions, wide shuffles, caching, and Python workers create executor/container pressure?
4. Distinguish JVM heap, Spark execution/storage memory, memory overhead, Python/native memory, and off-heap memory.
5. When might G1 GC help, and why is changing collector flags not a substitute for reducing allocations?
6. When should you unpersist, repartition, salt a key, or redesign an aggregation?

**Answer:** [Detailed answer](../answers/01-spark-execution-performance-and-testing-answers.md#q-spark-mem-001)
