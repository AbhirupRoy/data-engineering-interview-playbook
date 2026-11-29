# Snowflake Framework Engineering — Interview Questions

<a id="q-sf-fwk-001"></a>

## Q-SF-FWK-001 — Design a Reliable Snowflake Workload for a Shared Data Framework

**Difficulty:** Senior / Staff  
**Category:** Architecture, ingestion, reliability, governance, and cost  
**Question type:** Progressive system design and troubleshooting

**Scenario**

A reusable Python framework runs metadata-driven loads for around 100 application teams and thousands of entities. It supports full and incremental loads, object-storage staging, Snowflake transformations, audit, retries, and parallel execution. You own framework integration, not Snowflake account administration.

**Primary question**

Design the Snowflake architecture and operating model. Explain workload isolation, safe ingestion, performance diagnosis, cost control, and correctness. State the assumptions you need before choosing implementation details.

**Progressive interview sequence**

1. Would you use one warehouse, one per team, or workload-specific shared warehouses? What evidence determines the choice?
2. A query that took 30 seconds now takes 10 minutes although SQL is unchanged. What do you inspect before resizing or adding clustering?
3. A 5 TB table is frequently filtered by CUSTOMER_ID. Would you automatically cluster on it? When does the benefit justify maintenance cost?
4. Twenty thousand files arrive in object storage. Design loading, file tracking, malformed-file handling, late arrivals, and replay.
5. A run loads 70% of its data and fails. The orchestrator retries. How does the design prevent duplicates and identify what committed?
6. A candidate says MERGE makes a pipeline idempotent. Challenge the statement. What must be true about keys, duplicate source rows, ordering, and deletes?
7. Target MERGE commits, but Python crashes before recording SUCCESS. How should recovery work? Can target mutation and audit be atomic?
8. When would you use Streams and Tasks rather than Python orchestration? Explain offsets, transaction boundaries, and consumer behavior.
9. How do you prevent Team A from reading Team B's data? Which controls belong in Snowflake rather than Python?
10. Snowflake spend doubles. How do you attribute the increase and distinguish legitimate growth from a retry loop or inefficient query?
11. What metrics, audit fields, reconciliation checks, and alerts are required before production release?
12. Name the specific usage views you would query to investigate a doubled bill, including serverless features, and explain why `ACCOUNT_USAGE` and `INFORMATION_SCHEMA` give different answers for the same hour.

**Challenge prompts**

- Partition pruning is poor. What evidence might still make you reject clustering?
- A business key appears three times in staging with different source versions. Which row wins, and how is the ordering contract validated?
- Audit says FAILED but target data is correct. Do you reload, reconcile, or repair state?
- A warehouse is queuing queries. Would a multi-cluster warehouse solve one expensive query?
- An application team asks to provide arbitrary SQL through metadata. What boundary do you impose?

**Answer:** [Read the detailed answer](../answers/02-snowflake-framework-engineering-answers.md#q-sf-fwk-001)
