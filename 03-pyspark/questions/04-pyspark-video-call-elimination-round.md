# PySpark — Video-Call Elimination Round (10–15 Years)

**Purpose:** A separate 40-minute remote elimination round focused on Apache Spark/PySpark execution, debugging and correctness. AWS Glue bookmarks, Catalog, IAM, connections and CloudFormation are assessed in the [AWS Glue round](../../05-aws-cloud/questions/03-aws-glue-video-call-elimination-round.md).

Candidate explains reasoning aloud and may use a shared editor for pseudocode. No cluster access or former-employer code is required.

<a id="q-pyspark-vc-001"></a>
## Q-PYSPARK-VC-001 — Trace a DataFrame Action to Tasks
**Time: 7 minutes**

Consider this pipeline: read a large source, filter active records, group by customer_id, sum amount, then write Parquet. Talk through what happens from Python statement execution to output files. Identify when execution starts, what the driver does, what executors do, where shuffle occurs and what can fail.

**Probes**
1. How do you inspect the physical plan and connect it to stages/tasks in Spark UI?
2. Which operations are narrow versus wide here? What causes the shuffle?
3. If there are thousands of tasks but low executor utilization, what do you inspect before changing partition counts?

<a id="q-pyspark-vc-002"></a>
## Q-PYSPARK-VC-002 — The Join Is Slow: Prove the Cause
**Time: 9 minutes**

A 2 TB fact DataFrame joins a reference DataFrame estimated at 4 MB. The job takes 50 minutes. One task runs for 25 minutes while most finish quickly; shuffle read and spill are high. A teammate says, “Enable broadcast and AQE; it will be fixed.” Explain your investigation.

**Failure injection:** The reference grows to 900 MB after a source change, and one customer key represents 35% of fact rows.

**Probes**
1. What Spark UI evidence distinguishes skew from generally insufficient parallelism?
2. When is broadcast appropriate, and what are the driver/executor memory risks?
3. Explain AQE skew handling, repartitioning, salting and pre-aggregation. What correctness issue can careless salting introduce?

<a id="q-pyspark-vc-003"></a>
## Q-PYSPARK-VC-003 — Driver OOM, Executor OOM or Python Worker Memory?
**Time: 8 minutes**

A PySpark job intermittently fails with memory errors. One run reports driver OOM; another loses executors. The code includes collect(), toPandas(), a Python UDF, caching and a large join. Explain how you classify the failure and what you inspect before increasing memory.

**Probes**
1. Distinguish driver heap, executor JVM heap, off-heap/native memory and Python worker memory.
2. Why can toPandas() fail after distributed transformations complete?
3. When can caching increase failure risk, and how do you prove cached data is reused?

<a id="q-pyspark-vc-004"></a>
## Q-PYSPARK-VC-004 — Wrong Results After Retry or Repartition
**Time: 8 minutes**

A daily pipeline calculates latest customer state using row_number() over customer_id ordered only by event_timestamp, then writes partitioned Parquet in overwrite mode. Results differ between runs. A retry sometimes leaves unexpected output. Explain causes and propose deterministic, replay-safe design.

**Probes**
1. What happens when two records share a timestamp? How do you make ordering deterministic?
2. Explain repartition, coalesce and directory partitionBy. What problem does each solve?
3. Why is overwrite to a shared output location risky after partial failure? How do you publish a complete dataset?

<a id="q-pyspark-vc-005"></a>
## Q-PYSPARK-VC-005 — Replace Slow Python Logic and Test the Pipeline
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
