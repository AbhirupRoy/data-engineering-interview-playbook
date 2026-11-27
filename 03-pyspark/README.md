# PySpark and Apache Spark

**Scope:** Distributed data processing with Spark, from the execution model to production-scale performance and reliability.

## Question collections

- [Spark execution, performance, and testing](questions/01-spark-execution-performance-and-testing.md) — job/stage/task execution, skewed joins, partition sizing, PySpark tests, window execution, Python UDF overhead, and streaming recovery semantics.

## Detailed answer collections

- [Spark execution, performance, and testing — detailed answers](answers/01-spark-execution-performance-and-testing-answers.md)

## Planned coverage

- Driver, executors, cluster managers, DAGs, stages, tasks, and lazy evaluation.
- Catalyst, Tungsten, physical plans, and adaptive query execution.
- Narrow and wide transformations, shuffles, partitioning, and data skew.
- Joins, broadcast strategies, memory, caching, serialization, and garbage collection.
- Built-in functions versus UDFs, file sizing, Parquet, and predicate pushdown.
- Structured Streaming, checkpoints, recovery, and delivery semantics.
- EMR and EMR Serverless operational and resource considerations.

Distinguish logical correctness from distributed execution efficiency in every practical exercise.
