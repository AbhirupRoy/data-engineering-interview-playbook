# PySpark and Apache Spark — Interview Questions

All PySpark/Spark candidate-facing prompts are grouped in this file by execution, performance, testing, serialization/schema, Structured Streaming, and elimination-round scenarios. Detailed interviewer answers, follow-up answers, rubrics and references are in [PySpark — Detailed Interview Answers](../answers/pyspark-answers.md).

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-arch-001)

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-perf-001)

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-perf-002)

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-test-001)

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-sql-001)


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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-perf-003)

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

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-stream-001)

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

**Answer:** [Detailed answer](../answers/pyspark-answers.md#q-spark-mem-001)


---

<a id="q-spark-int-001"></a>

## Q-SPARK-INT-001 — Explain PySpark Serialization, Py4J, and Python/JVM Boundaries
**Ask it directly:** “A PySpark job is fast when written with DataFrame expressions but becomes slow and intermittently fails after a developer adds Python UDFs and custom objects in closures. Trace the Python driver/JVM/worker boundaries, explain what is serialized, and show how you would isolate and reduce the overhead.”

**Difficulty:** Senior  
**Category:** PySpark internals and performance  
**Question type:** Internals + troubleshooting

**Primary question**

A PySpark job uses Python UDFs and passes custom Python objects into distributed transformations. It is slower than an equivalent DataFrame expression and sometimes fails with serialization errors. Explain the roles of Python serialization, Py4J, the JVM, and Python workers. Describe how you would diagnose and reduce boundary-crossing overhead.

**Progressive follow-ups**

1. What is Py4J responsible for, and does every row in a DataFrame normally cross Py4J individually?
2. What is serialized when a Python closure is sent to executors?
3. Why can capturing a large object or SparkSession in a closure cause problems?
4. What is pickle used for in PySpark, and what are its limitations?
5. Compare Python UDFs, pandas UDFs, and native Spark SQL expressions.
6. Why can Scala transformations avoid some Python/JVM boundary costs, and what trade-offs remain?
7. What does schema-on-read mean in a data lake, and how does it differ from schema-on-write validation?
8. How would you test serialization behavior and prove that an optimization preserves null, type, and edge-case semantics?

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-int-001)


---

<a id="q-spark-stream-002"></a>

## Q-SPARK-STREAM-002 — Design a Stateful Structured Streaming Pipeline
**Ask it directly:** “You process clickstream events into 10-minute event-time aggregates. Events can be duplicated, arrive out of order, and be as much as 45 minutes late. Design the watermark, deduplication, state and output strategy. Explain what happens to late events at the boundary and how you prove state remains bounded after restart.”

**Difficulty:** Senior  
**Category:** Structured Streaming correctness and state management  
**Question type:** Scenario + implementation + failure analysis

**Primary question**

A PySpark Structured Streaming pipeline consumes clickstream events. Events can arrive out of order, be duplicated, and arrive up to 45 minutes after their event time. The pipeline must produce 10-minute event-time aggregates and suppress duplicate event IDs without allowing state to grow without bound.

Explain how you would design the query, choose a watermark, define output semantics, and validate correctness under late arrival, replay, and failure.

**Progressive follow-ups**

1. Distinguish event time, processing time, and ingestion time. Which timestamp should define the business window and why?
2. What does `withWatermark` represent? Does a 45-minute watermark mean every event older than 45 minutes is always dropped?
3. What conditions must hold for watermarking to clean aggregation state?
4. How do Append, Update, and Complete output modes change what is emitted and what state must be retained?
5. How would you deduplicate by event ID? What state is retained with and without a watermark?
6. How would a stalled or idle input affect watermark progress and state cleanup?
7. What changes when two streams with different watermark delays are joined? What is the default multiple-watermark policy, and what is the trade-off of choosing the maximum?
8. Which state-store and streaming-query metrics would you monitor?
9. What happens if the checkpoint directory is deleted, reused by another query, or the state schema changes?
10. How would you test late events just inside and outside the allowed delay, duplicate IDs, empty micro-batches, restart, and state growth?

**Answer:** [Read the detailed answer](../answers/pyspark-answers.md#q-spark-stream-002)


---

## PySpark — Video-Call Elimination Round (10–15 Years)

**Purpose:** A separate 40-minute remote elimination round focused on Apache Spark/PySpark execution, debugging and correctness. AWS Glue bookmarks, Catalog, IAM, connections and CloudFormation are assessed in the [AWS Glue round](../../05-aws-cloud/questions/aws-glue-questions.md).

Candidate explains reasoning aloud and may use a shared editor for pseudocode. No cluster access or former-employer code is required.

<a id="q-pyspark-vc-001"></a>
## Q-PYSPARK-VC-001 — Trace a DataFrame Action to Tasks

[Interviewer answer](../answers/pyspark-answers.md#answer-q-pyspark-vc-001)

**Time: 7 minutes**

Consider this pipeline: read a large source, filter active records, group by customer_id, sum amount, then write Parquet. Talk through what happens from Python statement execution to output files. Identify when execution starts, what the driver does, what executors do, where shuffle occurs and what can fail.

**Probes**
1. How do you inspect the physical plan and connect it to stages/tasks in Spark UI?
2. Which operations are narrow versus wide here? What causes the shuffle?
3. If there are thousands of tasks but low executor utilization, what do you inspect before changing partition counts?

<a id="q-pyspark-vc-002"></a>
## Q-PYSPARK-VC-002 — The Join Is Slow: Prove the Cause

[Interviewer answer](../answers/pyspark-answers.md#answer-q-pyspark-vc-002)

**Time: 9 minutes**

A 2 TB fact DataFrame joins a reference DataFrame estimated at 4 MB. The job takes 50 minutes. One task runs for 25 minutes while most finish quickly; shuffle read and spill are high. A teammate says, “Enable broadcast and AQE; it will be fixed.” Explain your investigation.

**Failure injection:** The reference grows to 900 MB after a source change, and one customer key represents 35% of fact rows.

**Probes**
1. What Spark UI evidence distinguishes skew from generally insufficient parallelism?
2. When is broadcast appropriate, and what are the driver/executor memory risks?
3. Explain AQE skew handling, repartitioning, salting and pre-aggregation. What correctness issue can careless salting introduce?

<a id="q-pyspark-vc-003"></a>
## Q-PYSPARK-VC-003 — Driver OOM, Executor OOM or Python Worker Memory?

[Interviewer answer](../answers/pyspark-answers.md#answer-q-pyspark-vc-003)

**Time: 8 minutes**

A PySpark job intermittently fails with memory errors. One run reports driver OOM; another loses executors. The code includes collect(), toPandas(), a Python UDF, caching and a large join. Explain how you classify the failure and what you inspect before increasing memory.

**Probes**
1. Distinguish driver heap, executor JVM heap, off-heap/native memory and Python worker memory.
2. Why can toPandas() fail after distributed transformations complete?
3. When can caching increase failure risk, and how do you prove cached data is reused?

<a id="q-pyspark-vc-004"></a>
## Q-PYSPARK-VC-004 — Wrong Results After Retry or Repartition

[Interviewer answer](../answers/pyspark-answers.md#answer-q-pyspark-vc-004)

**Time: 8 minutes**

A daily pipeline calculates latest customer state using row_number() over customer_id ordered only by event_timestamp, then writes partitioned Parquet in overwrite mode. Results differ between runs. A retry sometimes leaves unexpected output. Explain causes and propose deterministic, replay-safe design.

**Probes**
1. What happens when two records share a timestamp? How do you make ordering deterministic?
2. Explain repartition, coalesce and directory partitionBy. What problem does each solve?
3. Why is overwrite to a shared output location risky after partial failure? How do you publish a complete dataset?

<a id="q-pyspark-vc-005"></a>
## Q-PYSPARK-VC-005 — Replace Slow Python Logic and Test the Pipeline

[Interviewer answer](../answers/pyspark-answers.md#answer-q-pyspark-vc-005)

**Time: 8 minutes**

A job uses Python UDFs to parse dates, normalize strings and calculate business flags. The developer says “Python is faster.” Unit tests pass locally, but production output has duplicates and null-handling differences. Explain how you review the code and what test layers you add.

**Probes**
1. When prefer native Spark SQL functions over Python UDFs? When might Pandas UDFs help, and what overhead remains?
2. How can null semantics, ANSI casts, time zones and schema inference cause local/production differences?
3. How do you test duplicate preservation, tie-breaking, schema, partition-independent results and failure recovery?

---
