# Snowflake Dynamic Tables, Streams, and Tasks — Interview Questions

<a id="q-sf-dt-001"></a>

## Q-SF-DT-001 — Design Incremental Transformation Pipelines with Dynamic Tables, Streams, and Tasks

**Difficulty:** Senior / Staff  
**Category:** ELT architecture, incremental processing, orchestration, freshness, and cost  
**Question type:** Architecture decision + implementation + incident diagnosis

**Scenario**

A retail platform lands order CDC events into Snowflake every few seconds. The platform must maintain:
- A cleaned current-state orders dataset.
- A 15-minute-lag analytical aggregate by customer and day.
- A compliance archive that records every state transition, including deletes.
- A notification workflow that calls an external service when a high-value order is completed.

Design the transformation architecture. Decide where you would use Dynamic Tables, Streams, Tasks, and stored procedures. Explain how you would meet freshness requirements, preserve event history, handle deletes, recover from failures, and control compute cost.

Do not assume that Dynamic Tables are simply scheduled views, that target lag is a hard SLA, or that Streams and Tasks are obsolete.

**Progressive follow-ups**

1. What does a Dynamic Table materialize, and how does its declarative definition differ from a view, materialized view, and a Streams-and-Tasks pipeline?
2. What does `TARGET_LAG` mean? Is it a fixed refresh interval or a hard freshness guarantee? What is its minimum supported value?
3. Explain `REFRESH_MODE = INCREMENTAL`, `FULL`, `ADAPTIVE`, and `AUTO`. How do you verify what AUTO actually selected?
4. Why can a query be valid SQL but unsupported for incremental refresh? How would you discover and address that before production?
5. How does Snowflake coordinate refreshes across a dependency graph? What is `TARGET_LAG = DOWNSTREAM` useful for, and when can it leave a table stale indefinitely?
6. How would you decide between Dynamic Tables and Streams/Tasks for procedural logic, MERGE, side effects, multi-table transactions, or sub-minute orchestration?
7. A Dynamic Table is configured for a five-minute target lag but is 25 minutes behind. How would you investigate rather than immediately increasing the warehouse?
8. How do refresh failures, upstream failures, suspension, and retention expiry affect downstream tables? When might recreation or backfill be required?
9. How would you preserve every CDC event and delete if a Dynamic Table represents only the current transformed state?
10. Explain stream offsets and exactly when a stream advances. What happens when a task consumes a stream and the transaction rolls back?
11. Why should independent consumers normally have separate Streams? How would you prevent a stream from becoming stale?
12. How would you build a triggered task using `SYSTEM$STREAM_HAS_DATA`? What race, empty-stream, and retry considerations matter?
13. Can a stream be created on a Dynamic Table? What refresh-mode restriction applies, and what hybrid architecture does this enable?
14. How would you prevent duplicate external notifications when a task commits database changes but the external API call times out?
15. How would you monitor refresh health, actual lag, refresh actions, failures, and cost across a large Dynamic Table pipeline?
16. How would you test a migration from Streams/Tasks to Dynamic Tables without losing CDC history or changing business semantics?

**Answer:** [Read the detailed answer](../answers/05-snowflake-dynamic-tables-vs-streams-tasks-answers.md#q-sf-dt-001)
