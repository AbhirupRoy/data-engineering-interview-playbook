# Snowpark Python — Interview Questions

<a id="q-sf-sp-001"></a>

## Q-SF-SP-001 — Build and Optimize a Snowpark Python Transformation Pipeline

**Difficulty:** Senior / Staff  
**Category:** Python data engineering, ELT implementation, execution behavior, and performance  
**Question type:** Practical implementation + performance diagnosis

**Scenario**

A source table `RAW.PUBLIC.ORDER_EVENTS` receives order events throughout the day. It contains:

| Column | Type | Meaning |
|---|---|---|
| EVENT_ID | VARCHAR | Unique source event identifier |
| ORDER_ID | NUMBER | Business order identifier |
| CUSTOMER_ID | NUMBER | Customer identifier |
| EVENT_TYPE | VARCHAR | CREATED, UPDATED, or CANCELLED |
| EVENT_TS | TIMESTAMP_NTZ | Business event timestamp |
| SOURCE_SEQUENCE | NUMBER | Monotonically increasing source version per order |
| AMOUNT | NUMBER(12,2) | Order amount |

You need to build a reusable Python transformation that selects the latest event per order, excludes cancelled orders, calculates customer-level order count and revenue, and writes the result to a Snowflake target table. The input can contain millions of rows.

**Primary question**

Design and implement this transformation using Snowpark Python. Explain where the code executes, when SQL is submitted, how you prevent data from being pulled into the client, and how you would validate and optimize the resulting query.

**Progressive follow-ups**

1. What is a Snowpark DataFrame? How is it different from a pandas DataFrame and a PySpark DataFrame in terms of execution location, evaluation, and data movement?
2. Snowpark transformations are described as lazy. Which operations build a plan, and which operations trigger execution? What happens when you call `collect()`, `count()`, `show()`, or `save_as_table()`?
3. Does writing Python code automatically mean the transformation runs in a Python process? Explain the boundary between the client application, Snowpark API, generated SQL, and Snowflake execution engine.
4. How would you express latest-event selection deterministically? Why is ordering only by `EVENT_TS` potentially insufficient?
5. How would you inspect the generated SQL and execution plan? How would you use Query History and Query Profile after the statement executes?
6. When should you use native Snowpark DataFrame expressions or SQL instead of a Python UDF? What serialization and execution boundary does a UDF introduce?
7. When is a vectorized Python UDF appropriate? Does vectorization guarantee a speedup or a fixed batch size?
8. Compare a Snowpark DataFrame transformation, a Python UDF, a Python UDTF, and a Python stored procedure. Which one would you choose for relational transformations, scalar custom logic, row expansion, and orchestration?
9. What are the risks of calling `collect()` or `to_pandas()` on a large result? How would you return only a bounded diagnostic sample?
10. How do package dependencies, supported Python runtimes, imports, and deployment differ between a local Snowpark client application and code deployed as a UDF or stored procedure?
11. How would you test transformation logic without a Snowflake account, and which behaviors require Snowflake integration tests?
12. A pipeline becomes slower after a code change, although the DataFrame chain looks similar. How do you distinguish a changed query plan, poor pruning, join expansion, spilling, warehouse contention, and Python UDF overhead?
13. How would you make the write/retry behavior safe if the client times out after Snowflake commits but before the application records success?
14. How would you migrate a PySpark transformation to Snowpark? Which assumptions about partitions, actions, ordering, caching, and Python execution must be revisited?

**Challenge prompts**

- Two events for one order have the same `SOURCE_SEQUENCE`. What should the source contract guarantee, and what deterministic tie-breaker would you use?
- The candidate proposes `collect()` followed by a Python loop to select the latest event. Ask them to quantify the data movement and explain a set-based alternative.
- A Python UDF is 20% slower than the native expression it replaced. What evidence would justify keeping it?
- A successful table write is followed by a client timeout. What durable run key and reconciliation strategy prevent a blind duplicate retry?
- The output contains fewer orders than expected. How would you validate source uniqueness, cancellation semantics, null handling, and aggregate reconciliation?

**Answer:** [Read the detailed answer](../answers/06-snowflake-snowpark-python-answers.md#q-sf-sp-001)
