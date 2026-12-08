# PySpark — Video-Call Elimination Round (10–15 Years)

**Purpose:** A separate 40-minute remote elimination round focused on Apache Spark/PySpark execution, debugging and correctness. AWS Glue bookmarks, Catalog, IAM, connections and CloudFormation are assessed in the [AWS Glue round](../../05-aws-cloud/questions/03-aws-glue-video-call-elimination-round.md).

Candidate explains reasoning aloud and may use a shared editor for pseudocode. No cluster access or former-employer code is required.

<a id="q-pyspark-vc-001"></a>
## Q-PYSPARK-VC-001 — Trace a DataFrame Action to Tasks

[Interviewer answer](#answer-q-pyspark-vc-001)

**Time: 7 minutes**

Consider this pipeline: read a large source, filter active records, group by customer_id, sum amount, then write Parquet. Talk through what happens from Python statement execution to output files. Identify when execution starts, what the driver does, what executors do, where shuffle occurs and what can fail.

**Probes**
1. How do you inspect the physical plan and connect it to stages/tasks in Spark UI?
2. Which operations are narrow versus wide here? What causes the shuffle?
3. If there are thousands of tasks but low executor utilization, what do you inspect before changing partition counts?

<a id="q-pyspark-vc-002"></a>
## Q-PYSPARK-VC-002 — The Join Is Slow: Prove the Cause

[Interviewer answer](#answer-q-pyspark-vc-002)

**Time: 9 minutes**

A 2 TB fact DataFrame joins a reference DataFrame estimated at 4 MB. The job takes 50 minutes. One task runs for 25 minutes while most finish quickly; shuffle read and spill are high. A teammate says, “Enable broadcast and AQE; it will be fixed.” Explain your investigation.

**Failure injection:** The reference grows to 900 MB after a source change, and one customer key represents 35% of fact rows.

**Probes**
1. What Spark UI evidence distinguishes skew from generally insufficient parallelism?
2. When is broadcast appropriate, and what are the driver/executor memory risks?
3. Explain AQE skew handling, repartitioning, salting and pre-aggregation. What correctness issue can careless salting introduce?

<a id="q-pyspark-vc-003"></a>
## Q-PYSPARK-VC-003 — Driver OOM, Executor OOM or Python Worker Memory?

[Interviewer answer](#answer-q-pyspark-vc-003)

**Time: 8 minutes**

A PySpark job intermittently fails with memory errors. One run reports driver OOM; another loses executors. The code includes collect(), toPandas(), a Python UDF, caching and a large join. Explain how you classify the failure and what you inspect before increasing memory.

**Probes**
1. Distinguish driver heap, executor JVM heap, off-heap/native memory and Python worker memory.
2. Why can toPandas() fail after distributed transformations complete?
3. When can caching increase failure risk, and how do you prove cached data is reused?

<a id="q-pyspark-vc-004"></a>
## Q-PYSPARK-VC-004 — Wrong Results After Retry or Repartition

[Interviewer answer](#answer-q-pyspark-vc-004)

**Time: 8 minutes**

A daily pipeline calculates latest customer state using row_number() over customer_id ordered only by event_timestamp, then writes partitioned Parquet in overwrite mode. Results differ between runs. A retry sometimes leaves unexpected output. Explain causes and propose deterministic, replay-safe design.

**Probes**
1. What happens when two records share a timestamp? How do you make ordering deterministic?
2. Explain repartition, coalesce and directory partitionBy. What problem does each solve?
3. Why is overwrite to a shared output location risky after partial failure? How do you publish a complete dataset?

<a id="q-pyspark-vc-005"></a>
## Q-PYSPARK-VC-005 — Replace Slow Python Logic and Test the Pipeline

[Interviewer answer](#answer-q-pyspark-vc-005)

**Time: 8 minutes**

A job uses Python UDFs to parse dates, normalize strings and calculate business flags. The developer says “Python is faster.” Unit tests pass locally, but production output has duplicates and null-handling differences. Explain how you review the code and what test layers you add.

**Probes**
1. When prefer native Spark SQL functions over Python UDFs? When might Pandas UDFs help, and what overhead remains?
2. How can null semantics, ANSI casts, time zones and schema inference cause local/production differences?
3. How do you test duplicate preservation, tie-breaking, schema, partition-independent results and failure recovery?

---

## Interviewer instructions
- Use identical prompts, time boxes and scoring anchors for every candidate.
- Ask “what would you inspect next, and what result would change your hypothesis?” when answers become generic.
- Reveal the changed condition only after the candidate commits to an initial design.
- Let the candidate sketch a DAG, partition layout or pseudocode. Do not grade typing speed or syntax memorization.
- Keep Glue service behavior out of this round; isolate Spark engineering depth.



---

# Interviewer Answer Key and Scoring Rubric

**Interviewer-only section.** Do not share this section with candidates during the interview. Score observable reasoning, not exact wording.

## Format and scoring
40 minutes: Q001 7 min; Q002 9 min; Q003 8 min; Q004 8 min; Q005 8 min.

Score each question 0–4:
- 0: Fundamental misconception.
- 1: Terminology without causal reasoning.
- 2: Plausible but misses a major failure mode.
- 3: Correct model, evidence-led diagnosis and validation.
- 4: Explains trade-offs, edge cases and correctness implications.

Suggested pass bar: 15/20, with no score below 2 on execution, join diagnosis or memory. For independent senior ownership, target 17/20.

<a id="answer-q-pyspark-vc-001"></a>
## Q-PYSPARK-VC-001 — Trace a DataFrame Action to Tasks
[Back to question](#q-pyspark-vc-001)

**Expected answer:** DataFrame transformations are lazy; building the DataFrame constructs a logical plan. The terminal write is an action that triggers planning and execution. The driver coordinates planning and scheduling; executors run tasks on partitions. Stage boundaries commonly occur at shuffle exchanges. A filter is usually narrow and may be pushed toward the scan. A groupBy aggregation is wide and normally requires a shuffle, often with partial/map-side aggregation before the exchange. A file write is not automatically a transactional multi-file dataset commit.

**Answers to the probes**
1. **Physical plan and runtime:** use explain("formatted") to inspect logical/physical operators and exchanges. In Spark UI, correlate the SQL/DataFrame execution with stages and tasks; inspect input/output, shuffle read/write, task-duration distribution, spill, GC, scheduler delay and executor metrics. Explain which operator or metric supports the diagnosis.
2. **Narrow vs wide:** filter generally does not redistribute rows and is narrow. groupBy(customer_id).sum(amount) requires rows with the same key to meet, so it normally introduces an exchange/shuffle. Partial aggregation can reduce data before shuffle but does not remove the need to bring equal keys together.
3. **Thousands of tasks/low utilization:** inspect source split/partition count and file sizes, task duration/size, scheduler delay, available executor cores/slots, skew, listing/metadata overhead and whether tasks are too small. Check whether the job is waiting for resources or has insufficient parallelism. Do not change partition counts blindly without identifying the bottleneck.

**Red flags:** every DataFrame line executes immediately; cannot distinguish driver/executor; cannot identify aggregation shuffle; tunes without plan or task evidence.

**Score:** 0 no execution model; 1 jargon; 2 broad model but no evidence; 3 causal trace; 4 maps plan to runtime and sink semantics.

---

<a id="answer-q-pyspark-vc-002"></a>
## Q-PYSPARK-VC-002 — The Join Is Slow: Prove the Cause
[Back to question](#q-pyspark-vc-002)

**Expected answer:** Treat the 4 MB estimate as a hypothesis. Verify actual filtered/build-side size, statistics freshness, join type, physical plan and runtime metrics. One extreme task with high shuffle/spill suggests skew or a pathological partition, but prove it with task metrics and key-frequency distribution.

After the failure injection, 900 MB is not automatically safe to broadcast, and a key representing 35% of fact rows is a strong skew signal. AQE can use runtime statistics to coalesce post-shuffle partitions, convert supported join strategies and split skewed sort-merge join partitions when relevant rules/configuration apply. AQE does not guarantee every skewed plan is fixed.

**Answers to the probes**
1. **Skew evidence:** compare median, p95 and maximum task duration; shuffle read bytes/records; spill; GC; input rows; and partition sizes. Inspect key-frequency distribution for hot keys. One or a few straggler tasks with disproportionate bytes/rows indicates skew more strongly than uniformly slow tasks.
2. **Broadcast decision:** verify filtered build-side size and physical plan, not just a stale estimate. Consider in-memory/serialized expansion, driver collection/build pressure, executor memory, concurrent broadcasts and join-type support. Broadcasting avoids shuffling the large side for supported joins but replicates the build side to executors. A 900 MB relation should not be broadcast by reflex.
3. **AQE, salting and pre-aggregation:** AQE can split skewed shuffle partitions for supported sort-merge joins and may replicate the matching side as part of that strategy. Manual salting for a hot key typically assigns salt buckets to large-side rows and replicates matching small-side row(s) across those buckets, then joins on key and salt. Salting only one side without replication loses matches; careless replication can multiply results. Pre-aggregate only if aggregation preserves required join semantics and output grain.

**Red flags:** always broadcasts a small-looking input; says AQE fixes everything; salts only one side; changes join semantics to improve runtime.

**Score:** 0 blind tuning; 1 names strategies; 2 partial diagnosis; 3 evidence-based strategy; 4 explains skew, memory, correctness and trade-offs.

---

<a id="answer-q-pyspark-vc-003"></a>
## Q-PYSPARK-VC-003 — Driver OOM, Executor OOM or Python Worker Memory?
[Back to question](#q-pyspark-vc-003)

**Expected answer:** Classify the process and failure phase using exception/exit reason, driver and executor logs, Spark UI, container/runtime metrics and GC evidence. Do not infer the failing process from “out of memory” alone.

**Answers to the probes**
1. **Memory domains:** driver JVM heap covers planning, metadata, collected results and driver-side objects. Executor JVM heap covers task execution, joins, aggregation and cached blocks. Off-heap/native memory includes direct buffers, compression, networking and other native allocations. Python worker memory covers Python UDF objects and Python-side allocations; container memory overhead can include non-heap and Python processes depending on deployment/runtime.
2. **Why toPandas() fails:** it collects the distributed result to the driver and materializes it as a local pandas DataFrame. Local representation can be much larger than compressed source data. Arrow can improve transfer efficiency but does not make the result distributed or remove driver-memory limits.
3. **Cache risk and proof:** caching consumes executor storage memory (and possibly disk), can evict useful blocks, trigger recomputation/spill and compete with execution memory. Persist only when the same expensive result is reused enough to justify the cost. Verify reuse with Spark UI Storage/persisted RDD information, stage metrics and whether later actions read cached blocks rather than recomputing lineage.

**Red flags:** increases driver memory for an executor failure; claims Arrow removes toPandas() limits; caches every intermediate; cannot identify which process was killed.

**Score:** 0 no memory model; 1 “increase memory”; 2 partial classification; 3 process-specific diagnosis; 4 measured remediation and validation.

---

<a id="answer-q-pyspark-vc-004"></a>
## Q-PYSPARK-VC-004 — Wrong Results After Retry or Repartition
[Back to question](#q-pyspark-vc-004)

**Expected answer:** Ordering by timestamp alone is not deterministic when two records share a timestamp. row_number() requires a total ordering for reproducible latest-row selection. Use a stable source sequence/version, event ID or ingestion sequence with explicitly defined business precedence; do not invent arbitrary precedence.

**Answers to the probes**
1. **Timestamp ties:** ask the business/source owner what determines the winner. Add a stable, unique tie-breaker such as source sequence/version or event ID only if it represents valid precedence. If no meaningful ordering exists, surface the ambiguity rather than pretending the result is deterministic.
2. **Partition operations:** repartition(n, cols...) redistributes data and generally shuffles; with columns it uses hash partitioning. Use repartitionByRange(...) when range partitioning is intended. Both can change execution parallelism. coalesce(n) usually reduces partitions with less data movement and does not increase parallelism in the normal DataFrame API use. partitionBy(...) on a write creates directory/table layout; it is not the same as execution partition count. High-cardinality directory partitioning can create many small files.
3. **Safe publication:** a shared-path overwrite after partial failure can leave consumers with incomplete or mixed output depending on filesystem, committer and table format. Write to an isolated batch/version path, validate it, then publish a manifest/commit marker or use a transactional table format. Make retries batch-scoped and idempotent; do not assume multi-file object-store overwrite is universally atomic.

**Red flags:** assumes Spark preserves input order; treats dropDuplicates as a deterministic latest-row rule; confuses compute repartitioning with directory partitioning; assumes multi-file overwrite is universally atomic.

**Score:** 0 no determinism; 1 generic dedup; 2 partial; 3 deterministic/replay-safe; 4 includes business precedence and consumer publication.

---

<a id="answer-q-pyspark-vc-005"></a>
## Q-PYSPARK-VC-005 — Replace Slow Python Logic and Test the Pipeline
[Back to question](#q-pyspark-vc-005)

**Expected answer:** Prefer native Spark SQL/DataFrame expressions for built-in parsing, string/date operations, conditions and arithmetic. Catalyst can optimize native expressions and they avoid much Python/JVM boundary overhead. Python UDFs add serialization/execution overhead and may limit optimizer visibility. Pandas UDFs use Arrow/vectorized batches and can help for logic not expressible natively, but still require Python execution, batch-memory management and compatible type/null behavior.

**Answers to the probes**
1. **Native vs Python UDF:** use native functions when the operation is expressible in Spark SQL. Consider a Pandas UDF for genuinely vectorizable custom logic that cannot reasonably be expressed natively; benchmark it because Arrow transfer, Python execution, batch sizing and memory still matter. “Python is faster” is not a valid general rule.
2. **Environment/semantic differences:** test explicit schemas and account for null semantics, ANSI mode/cast failures, timestamp type and session time zone, parsing policy, locale/format assumptions and schema inference. Compare effective Spark version and relevant SQL configuration between local and production.
3. **Test strategy:** pure Python unit tests for isolated functions; Spark transformation tests with explicit schemas; fixtures for null/malformed/duplicate/equal-timestamp/empty inputs; assertions for schema, row multiplicity and business invariants; integration tests against deployed runtime/formats/connectors; failure/replay tests for idempotent publication; performance tests using representative volume and key distributions. Do not assume row ordering unless explicitly sorted.

**Red flags:** Python UDF is faster because Python is easier; happy-path-only tests; inferred schemas; unbounded collect() in tests; cannot assert duplicate behavior.

**Score:** 0 no test model; 1 happy path; 2 unit tests only; 3 layered tests/native expression reasoning; 4 semantics, runtime, replay and performance covered.

---

## Elimination guidance
Not senior-ready for independent PySpark ownership if, after clarification, the candidate cannot explain lazy execution/shuffles, recommends broadcast/AQE/salting without evidence, cannot distinguish driver/executor/Python memory, cannot make latest-record logic deterministic, confuses repartition with output partitioning, or has no edge-case/replay test strategy.

One forgotten API detail is not decisive. Look for causal reasoning, safe assumptions, evidence and willingness to revise a hypothesis.

## References
- [Spark 3.5 SQL performance tuning and AQE](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html)
- [Spark 3.5 DataFrame repartition API](https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html)
- [Spark 3.5 DataFrame repartitionByRange API](https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartitionByRange.html)
- [Spark SQL guide](https://spark.apache.org/docs/3.5.7/sql-ref.html)
- [Spark configuration reference](https://spark.apache.org/docs/3.5.7/configuration.html)

Use the deployed Spark version when validating AQE defaults and supported optimizations.