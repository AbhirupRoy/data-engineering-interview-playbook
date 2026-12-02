# Practical Data Engineering Exercises — Detailed Answers

<a id="q-practical-de-001"></a>

## Q-PRACTICAL-DE-001 — Implement and Explain a Customer Transaction Transformation

[Back to question](../questions/01-practical-data-engineering.md#q-practical-de-001)

### 1. State the contract before coding

Assume:
- Customers: customer_id, city.
- Transactions: transaction_id, customer_id, event_sequence, transaction_ts, transaction_amount.
- transaction_id identifies the logical transaction; event_sequence orders revisions of the same transaction.
- For duplicate transaction IDs, keep the greatest source sequence. Conflicting payloads at the same sequence are quarantined rather than arbitrarily selected.
- Null customer IDs and invalid amounts are rejected or quarantined; missing city is mapped to an explicit unknown bucket only if business policy permits it.

A candidate should ask these questions instead of inventing semantics.

### 2. Deterministic deduplication

Use a stable ordering field, not an arbitrary partition order:

Before ranking, enforce the same-sequence conflict rule. This preflight identifies a transaction revision whose payload is not identical across duplicate deliveries:

~~~sql
SELECT
    transaction_id,
    event_sequence
FROM transactions
GROUP BY transaction_id, event_sequence
HAVING COUNT(DISTINCT customer_id) > 1
    OR COUNT(*) <> COUNT(customer_id)
    OR COUNT(DISTINCT transaction_ts) > 1
    OR COUNT(*) <> COUNT(transaction_ts)
    OR COUNT(DISTINCT transaction_amount) > 1
    OR COUNT(*) <> COUNT(transaction_amount);
~~~

If this query returns any rows, quarantine the conflicting revisions and **do not publish the batch** until the source contract or conflict policy resolves them. This gate also catches NULL-versus-non-NULL payload differences; identical duplicate deliveries remain safe to collapse.

After the gate passes, rank the events:

~~~sql
WITH ranked_events AS (
  SELECT t.*,
         ROW_NUMBER() OVER (
           PARTITION BY transaction_id
           ORDER BY event_sequence DESC, transaction_ts DESC
         ) AS rn
  FROM transactions t
)
SELECT *
FROM ranked_events
WHERE rn = 1;
~~~

The tie-break is only valid if the source contract makes it deterministic. If equal sequence values can carry conflicting payloads, detect and quarantine them.

### 3. Complete SQL solution and expected result

The following query is self-contained against the supplied tables. It first chooses the winning event version, then aggregates by customer, and finally ranks customers within each city.

~~~sql
WITH ranked_events AS (
  SELECT t.*,
         ROW_NUMBER() OVER (
           PARTITION BY transaction_id
           ORDER BY event_sequence DESC, transaction_ts DESC
         ) AS event_rank
  FROM transactions t
),
deduplicated_transactions AS (
  SELECT transaction_id, customer_id, transaction_amount
  FROM ranked_events
  WHERE event_rank = 1
),
customer_totals AS (
  SELECT c.city,
         c.customer_id,
         SUM(t.transaction_amount) AS total_amount
  FROM customers c
  JOIN deduplicated_transactions t
    ON t.customer_id = c.customer_id
  GROUP BY c.city, c.customer_id
),
ranked_customers AS (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY city
           ORDER BY total_amount DESC, customer_id
         ) AS city_rank
  FROM customer_totals
)
SELECT city, customer_id, total_amount
FROM ranked_customers
WHERE city_rank <= 2
ORDER BY city, city_rank;
~~~

Expected output:

| city | customer_id | total_amount |
|---|---:|---:|
| Kolkata | 1 | 120.00 |
| Kolkata | 2 | 120.00 |
| Pune | 3 | 80.00 |

The customer_id secondary sort makes the two equal Kolkata totals deterministic. ROW_NUMBER returns no more than two customers per city.

### 4. Ranking and tie semantics

The query above uses ROW_NUMBER with customer_id as a stable secondary sort. It returns no more than two rows per city. If the business asks to include all ties at the second position, use RANK or DENSE_RANK according to whether gaps in rank are desired. Explain the tie policy to the interviewer before choosing the function.

### 5. PySpark implementation outline

Use DataFrame built-ins for filtering, windowing, joins, and aggregation. Avoid Python UDFs when native expressions express the same logic. Define explicit schemas and parse/cast with observable invalid-record handling. Do not collect the full dataset to the driver.

### 6. Tests

Create small fixtures with:
- Duplicate transaction ID with different source sequences.
- Conflicting events at the same sequence.
- Equal customer totals at the rank boundary.
- Null keys, null amount, invalid amount, and unknown customer.
- Customer with no transactions.

Assert exact rows and types. Add property-style tests for invariants such as one selected event per transaction ID and no customer appearing more than twice per city under ROW_NUMBER.

### 7. Scale and skew

At large scale, inspect partition distribution and shuffle metrics. A hot key can dominate aggregation or joins. Salting an aggregation requires partial aggregation by (key, salt) followed by a second aggregation by key. For joins, salt assignment must be consistent on the large side and the smaller side must be replicated or expanded across matching salts; random salting on only one side breaks join correctness.

### 8. Evaluation

- **Weak:** Produces code without defining duplicate or tie behavior.
- **Competent:** Correctly deduplicates, aggregates, ranks, and tests basic cases.
- **Strong:** Defines deterministic ordering, malformed-data policy, expected output, and distributed execution implications.
- **Exceptional:** Demonstrates invariants, scale strategy, idempotent publication, and a clear explanation of alternative tie semantics.

<a id="q-practical-de-002"></a>

## Q-PRACTICAL-DE-002 — Review and Optimize a Suspicious PySpark Pipeline

[Back to question](../questions/01-practical-data-engineering.md#q-practical-de-002)

### 1. Execution behavior

Reading a DataFrame and applying repartition, groupBy, and cache constructs a plan; it does not necessarily execute the data immediately. The write is an action and triggers execution. Caching marks the result for reuse; it is not useful when the result is consumed only once unless there is another consumer in the same execution lifecycle.

For DataFrames in modern Spark SQL, the default cache storage level is MEMORY_AND_DISK_DESER; do not confuse this with the default RDD cache storage level. Confirm the Spark version and API being used.

### 2. Repartition and aggregation

repartition(500, customer_id) causes a shuffle to redistribute rows by key. The aggregation itself may require a shuffle if the existing partitioning does not satisfy the physical plan. The explicit repartition may be redundant or may help if reused by subsequent operations; inspect explain(formatted) and the SQL UI rather than assuming.

A fixed count of 500 is not universally appropriate. Choose partition sizing from data volume, task duration, cluster parallelism, and skew. A hot customer can still dominate one partition after hash partitioning.

### 3. Overwrite and publication risk

A plain overwrite may expose operational risk if the output is consumed while being replaced, if the path overlaps the input, or if the job fails during publication. Object stores do not provide a general multi-object atomic directory rename. Use a run-specific staging prefix and a validated manifest/commit marker, or a transactional table format with a supported commit protocol. Ensure readers follow the publication contract.

### 4. Diagnose with evidence

Inspect:
- Physical plan and exchange operators.
- Number and size of input files.
- Shuffle read/write and spill.
- Task duration distribution and skew.
- Executor memory, GC, and failed tasks.
- Output file count and sizes.
- Whether the output is reused downstream.

### 5. A disciplined revision

Remove caching if there is no reuse. Remove explicit repartition if it adds an unnecessary shuffle. If a redistribution is needed, justify partition count and key distribution. Preserve output semantics and publication guarantees. Compare baseline and revised plans, runtime, cost, and exact output equivalence.

### 6. Evaluation

- **Weak:** Removes or adds transformations based on intuition.
- **Competent:** Understands lazy execution and inspects the physical plan.
- **Strong:** Reasons about shuffle, skew, cache reuse, overwrite semantics, and measured output equivalence.
- **Exceptional:** Treats the write as a data-publication contract and tests failure/retry behavior as well as performance.

---

## Progressive follow-up answers

These answers follow the two exercises in the [practical data engineering questions](../questions/01-practical-data-engineering.md).

<a id="q-practical-de-001-follow-ups"></a>

### Q-PRACTICAL-DE-001 — Follow-up answers

1. **Schemas, keys, and duplicate meaning:** Define customer and transaction schemas, transaction business key, source event identity, revision/version sequence, timestamp, and nullability. Equal amounts do not make events duplicates; use source event ID and version to distinguish repeated delivery from legitimate separate transactions.
2. **Nulls and invalid values:** Define whether null customer IDs are rejected/quarantined, missing cities map to an explicit unknown member, negative amounts represent refunds or invalid data, and malformed timestamps are quarantined. Do not silently coerce unknown values to zero.
3. **Ranking ties:** Use ROW_NUMBER with a stable customer_id tie-breaker for exactly two rows. Use RANK/DENSE_RANK if the requirement includes all ties at the cutoff; state that the result may exceed two rows.
4. **Determinism:** Run the same input in different partition/order arrangements and assert identical winners and output. Include equal timestamps, equal amounts, duplicate deliveries, and conflicting versions; require a complete stable ordering.
5. **Safe publication:** Write to an immutable run-specific prefix, validate schema/counts/totals, then publish a manifest/commit marker conditionally. Readers consume only committed runs. A retry checks the logical batch ID and returns/reconciles the existing commit rather than appending duplicates.
6. **Billions and skew:** Filter/project early, aggregate at the correct grain, inspect key distribution and task metrics, choose shuffle partitions from measured data/cluster capacity, and handle hot keys only with semantics-preserving techniques. Avoid collecting data to the driver; benchmark output layout and use a transactional table format where its guarantees are needed.

<a id="q-practical-de-002-follow-ups"></a>

### Q-PRACTICAL-DE-002 — Follow-up answers

1. **Lazy/action:** read, repartition, groupBy, and cache are transformations/planning operations; the write is an action that triggers execution. Cache marks the result for persistence but does not necessarily materialize it until an action.
2. **Does repartition eliminate aggregation shuffle?** Not universally. It may establish compatible partitioning, but optimizer planning, hash partitioning, exchange reuse, and physical plan determine whether another exchange is needed. Inspect EXPLAIN and the SQL UI.
3. **Skew:** A hot customer creates an oversized partition and long-running task with possible spill/OOM. Inspect per-task input, duration, shuffle, spill, and key frequency; repartitioning by the same hot key does not split that key.
4. **Cache one-use result:** Usually not useful when consumed only once; it adds materialization and memory/storage pressure. DataFrame default persistence level is version-dependent; in Spark 3.x the commonly documented default for cache() is MEMORY_AND_DISK_DESER. Confirm the exact deployed Spark version/API.
5. **Input/output overlap:** Overwriting a path that is also being read can delete or replace files while Spark still needs them, causing missing-file errors or partial output. Use separate staging paths and never overwrite the active input prefix.
6. **Atomic/safe publication:** Write to a unique staging/run path, validate, then conditionally publish a manifest/pointer. Or use a table format with a supported atomic metadata commit. Object-store directory rename is not a transaction.
7. **Metrics:** Inspect physical plan exchanges and aggregate strategy, task duration distribution, input/output, shuffle read/write, spill, GC, skew, file counts/sizes, and executor failures. Compare estimates with actual rows and bytes.
8. **Prove equivalence:** Compare schema, row-level results, deterministic key sets, counts, and exact/decimal aggregates on representative fixtures and production samples. Include nulls, duplicates, skew, and failure/retry cases; benchmark only after correctness passes.

