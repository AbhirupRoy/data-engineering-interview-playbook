# PySpark and Apache Spark

**Scope:** Distributed data processing with Spark, from the execution model to production-scale performance and reliability.

## Question collections

- [Spark execution, performance, and testing](questions/01-spark-execution-performance-and-testing.md) — job/stage/task execution, skewed joins, partition sizing, PySpark tests, window execution, Python UDF overhead, and streaming recovery semantics.
- [Serialization and schema contracts](questions/02-pyspark-serialization-and-schema.md) — Py4J, Python workers, pickle/closure serialization, UDF boundaries, Scala trade-offs, and schema-on-read versus schema-on-write.
- [Structured Streaming state, watermarks, and late data](questions/03-structured-streaming-state-and-watermarks.md) — event-time windows, lateness guarantees, state cleanup, deduplication, stream-stream joins, checkpoint compatibility, and state observability.
- [PySpark video-call elimination round — questions and interviewer answers](questions/04-pyspark-video-call-elimination-round.md) — five time-boxed verbal scenarios with follow-up probes, expected answers, red flags, scoring and elimination signals on the same page.

## Detailed answer collections

- [Spark execution, performance, and testing — detailed answers](answers/01-spark-execution-performance-and-testing-answers.md)
- [Serialization and schema contracts — detailed answers](answers/02-pyspark-serialization-and-schema-answers.md)
- [Structured Streaming state and watermarks — detailed answers](answers/03-structured-streaming-state-and-watermarks-answers.md)
- [PySpark video-call elimination round — interviewer answer key and scoring rubric](questions/04-pyspark-video-call-elimination-round.md#interviewer-answer-key-and-scoring-rubric)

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
