# PySpark and Apache Spark

**Scope:** Distributed data processing with Spark, from the execution model to production-scale performance and reliability.

## Consolidated question collection

- [PySpark and Apache Spark — all interview questions](questions/pyspark-questions.md) — execution, performance, joins/skew, partitioning, testing, SQL/window execution, Python/JVM serialization, schema contracts, Structured Streaming, state/watermarks, and the 10–15-year video-call elimination round.

## Consolidated answer collection

- [PySpark — detailed interviewer answers](answers/pyspark-answers.md) — full model answers, progressive follow-ups, worked examples, interviewer calibration, red flags, scoring and references for all question sections.

The earlier topic-specific files are retained temporarily as source/recovery copies while the consolidated collections are verified. They are not the preferred navigation entry points.

## Planned coverage

- Driver, executors, cluster managers, DAGs, stages, tasks, and lazy evaluation.
- Catalyst, Tungsten, physical plans, and adaptive query execution.
- Narrow and wide transformations, shuffles, partitioning, and data skew.
- Joins, broadcast strategies, memory, caching, serialization, and garbage collection.
- Built-in functions versus UDFs, file sizing, Parquet, and predicate pushdown.
- Structured Streaming, checkpoints, recovery, delivery semantics, event-time watermarks, stateful deduplication, and late-data policies.
- EMR and EMR Serverless operational and resource considerations.

Distinguish logical correctness from distributed execution efficiency in every practical exercise.

## End-to-end CDC pipeline practical exercise

The cross-topic [end-to-end PySpark CDC pipeline exercise](../11-practical-challenges/questions/02-pyspark-cdc-lakehouse-pipeline.md) applies the topic concepts in one integrated scenario. Its [detailed answer](../11-practical-challenges/answers/02-pyspark-cdc-lakehouse-pipeline-answers.md) covers explicit Parquet schemas, CDC ordering and deletes, quarantine, dimension integrity, skew-aware joins, partitioned output, publication safety, and pytest.

## Engineering examples and review notes

The detailed answers include worked examples for:
- Diagnosing skew from task-level evidence and applying deterministic salting to hot-key joins without losing matches.
- Inspecting effective AQE and shuffle configuration before tuning.
- Choosing output partitioning and file sizing while distinguishing DataFrame repartitioning from directory partitioning.
- Testing schemas and duplicate-preserving row results with small pytest fixtures.
- Designing replay-safe Structured Streaming writes and failure-injection tests.
- Replacing avoidable Python UDFs with native expressions and keeping Python closures small.

These examples are instructional. Validate configuration and connector behavior against the exact Spark distribution and version used in an interview scenario or production environment. The examples are not a substitute for a measured Spark UI/physical-plan diagnosis.

## Review status

An initial technical-depth pass has expanded the existing question-answer pairs without changing their IDs or creating duplicate primary questions. Remaining coverage gaps include a fully runnable multi-file project fixture, a more comprehensive memory/GC and executor sizing scenario, and version-specific EMR/EMR Serverless operational exercises.

## Memory and garbage-collection troubleshooting

The [Spark execution collection](questions/01-spark-execution-performance-and-testing.md) includes a senior incident scenario covering driver/executor pressure, JVM GC, Python/native memory, skew, spill, caching, and evidence-led tuning.
