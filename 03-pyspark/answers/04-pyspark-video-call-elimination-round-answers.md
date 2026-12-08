# PySpark — Video-Call Elimination Round: Interviewer Answers

[Back to candidate questions](../questions/04-pyspark-video-call-elimination-round.md)

## Format and scoring
40 minutes: Q001 7 min; Q002 9 min; Q003 8 min; Q004 8 min; Q005 8 min.

Score each 0–4: 0 = fundamental misconception; 1 = terminology without causal reasoning; 2 = plausible but misses a major failure mode; 3 = correct model and evidence-led solution; 4 = explains trade-offs, edge cases and validation.

Suggested pass bar: 15/20, with no score below 2 on execution, join diagnosis or memory. For independent senior ownership, target 17/20.

<a id="q-pyspark-vc-001"></a>
## Q-PYSPARK-VC-001 — Trace a DataFrame Action to Tasks
[Back to question](../questions/04-pyspark-video-call-elimination-round.md#q-pyspark-vc-001)

**Expected:** Transformations are lazy; building the DataFrame creates a logical plan. The terminal write is an action that triggers planning and execution. Driver coordinates planning/scheduling; executors run tasks on partitions. Stages are separated by shuffle boundaries. A filter is commonly narrow and can be pushed toward the scan; groupBy aggregation normally requires an exchange/shuffle. Writing files is not automatically a transactional multi-file dataset commit.

**Probes:** Ask for explain(formatted) and Spark UI SQL/stage evidence. Candidate should connect physical operators with shuffle read/write, task duration distribution, spill, GC, input/output and executor metrics. Thousands of tasks with low utilization requires checking source partition count, task sizes, scheduler delay, available cores, skew, listing and tiny-file overhead before blindly tuning partitions.

**Red flags:** Every DataFrame line executes immediately; cannot distinguish driver/executor; cannot identify aggregation shuffle; tunes without task evidence.

**Score:** 0 no execution model; 1 jargon; 2 broad model but no evidence; 3 causal trace; 4 maps plan to runtime and sink semantics.

---

<a id="q-pyspark-vc-002"></a>
## Q-PYSPARK-VC-002 — The Join Is Slow: Prove the Cause
[Back to question](../questions/04-pyspark-video-call-elimination-round.md#q-pyspark-vc-002)

**Expected:** A 4 MB estimate is only a hypothesis. Verify filtered/build-side size, statistics, serialized/in-memory expansion, join type and physical plan. One extreme task with high shuffle/spill suggests skew or a pathological partition; prove it with task metrics and key-frequency distribution.

After injection, 900 MB is not automatically safe to broadcast, and a key representing 35% of rows is a clear skew signal. AQE can use runtime statistics to coalesce partitions, change some join strategies and handle skew for supported plans/configurations; it is not magic.

**Probes:** Compare median/p95/max task duration, input records/bytes, shuffle read, spill, GC and key frequencies. Broadcast avoids shuffling the large side for supported joins but replicates the build side to executors; account for actual in-memory size, driver build and executor memory. Salting must split the hot key consistently across both sides (often by replicating the small matching side); careless salt assignment loses matches or duplicates output. Pre-aggregate only when semantics permit.

**Red flags:** Always broadcast small-looking inputs; AQE fixes everything; salts one side only; changes join semantics to improve runtime.

**Score:** 0 blind tuning; 1 names strategies; 2 partial diagnosis; 3 evidence-based strategy; 4 explains skew, memory, correctness and trade-offs.

---

<a id="q-pyspark-vc-003"></a>
## Q-PYSPARK-VC-003 — Driver OOM, Executor OOM or Python Worker Memory?
[Back to question](../questions/04-pyspark-video-call-elimination-round.md#q-pyspark-vc-003)

**Expected:** Classify the process and phase using exception/exit reason, driver and executor logs, Spark UI, container/runtime metrics and GC evidence.

- Driver: planning, metadata/listing, collecting results, large local objects or toPandas.
- Executor JVM: shuffle, joins, aggregation, cache, object overhead, skew, spill and GC.
- Python/native process: Python UDF object expansion, Arrow/Pandas buffers, serialization and native allocations.

collect() and toPandas() bring data to the driver. toPandas materializes a local pandas object and can require substantially more memory than compressed input. Arrow improves transfer efficiency but does not remove driver-memory limits. Cache can consume storage memory/disk, cause eviction/spill and worsen pressure; persist only when reuse justifies it and verify cache hits/recomputation in UI.

**Red flags:** Increases driver memory for executor failure; claims Arrow removes toPandas limits; caches every intermediate; cannot identify which process was killed.

**Score:** 0 no memory model; 1 “increase memory”; 2 partial classification; 3 process-specific diagnosis; 4 measured remediation and validation.

---

<a id="q-pyspark-vc-004"></a>
## Q-PYSPARK-VC-004 — Wrong Results After Retry or Repartition
[Back to question](../questions/04-pyspark-video-call-elimination-round.md#q-pyspark-vc-004)

**Expected:** Ordering by timestamp alone is not deterministic when ties exist. row_number needs a total ordering for reproducible latest-row selection: stable source sequence/version, event ID or ingestion sequence with defined business precedence. Do not invent arbitrary precedence.

repartition redistributes data and may shuffle. coalesce usually reduces partitions with less data movement and cannot increase parallelism. partitionBy on write creates directory/table layout; it is not the same as execution partition count. High-cardinality partition columns can create many small files.

Shared-path overwrite can expose partial/inconsistent output depending on sink and committer behavior. Use isolated batch/version output plus validation and publication protocol, or a transactional table format. Retries must be idempotent and batch-scoped.

**Red flags:** Assumes Spark preserves input order; dropDuplicates is a deterministic latest-row rule; confuses compute repartitioning with directory partitioning; assumes multi-file object-store overwrite is universally atomic.

**Score:** 0 no determinism; 1 generic dedup; 2 partial; 3 deterministic/replay-safe; 4 includes business precedence and consumer publication.

---

<a id="q-pyspark-vc-005"></a>
## Q-PYSPARK-VC-005 — Replace Slow Python Logic and Test the Pipeline
[Back to question](../questions/04-pyspark-video-call-elimination-round.md#q-pyspark-vc-005)

**Expected:** Prefer native Spark SQL/DataFrame expressions for built-in parsing, string/date operations, conditions and arithmetic: Catalyst can optimize them and avoid Python/JVM boundary costs. Python UDFs add serialization/execution overhead and may limit optimizer visibility. Pandas UDFs use Arrow/vectorized batches and can help for logic not expressible natively, but still require Python execution, batch-memory management and compatible types/null behavior.

Test equivalent semantics on representative volume before accepting a performance claim. Consider ANSI cast behavior, null handling, timestamp/time-zone settings, schema inference and runtime differences.

**Test layers:** pure Python unit tests for isolated logic; Spark transformations with explicit schemas; null/malformed/duplicate/equal-timestamp/empty input cases; schema, multiplicity and invariant assertions; integration tests against deployed runtime and formats/connectors; failure/replay tests for idempotent publication; performance tests with representative distributions. Do not assume row ordering unless explicitly sorted.

**Red flags:** Python UDF is faster because Python is easier; happy-path-only tests; inferred schemas; unbounded collect in tests; cannot assert duplicate behavior.

**Score:** 0 no test model; 1 happy path; 2 unit tests only; 3 layered tests/native expression reasoning; 4 semantics, runtime, replay and performance covered.

---

## Elimination guidance
Not senior-ready for independent PySpark ownership if, after clarification, the candidate cannot explain lazy execution/shuffles, recommends broadcast/AQE/salting without evidence, cannot distinguish driver/executor/Python memory, cannot make latest-record logic deterministic, confuses repartition with output partitioning, or has no edge-case/replay test strategy.

One forgotten API detail is not decisive. Look for causal reasoning, safe assumptions, evidence and willingness to revise a hypothesis.

## References
- [Spark 3.5 SQL performance tuning and AQE](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html)
- [Spark SQL guide](https://spark.apache.org/docs/3.5.7/sql-ref.html)
- [Spark configuration reference](https://spark.apache.org/docs/3.5.7/configuration.html)

Use the deployed Spark version when validating AQE defaults and supported optimizations.
