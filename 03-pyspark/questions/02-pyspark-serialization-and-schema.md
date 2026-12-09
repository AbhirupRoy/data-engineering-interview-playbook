# PySpark Serialization and Schema Contracts — Interview Questions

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

**Answer:** [Read the detailed answer](../answers/02-pyspark-serialization-and-schema-answers.md#q-spark-int-001)
