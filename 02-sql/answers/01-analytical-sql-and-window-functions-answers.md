# Analytical SQL and Window Functions — Detailed Answers

<a id="q-sql-win-001"></a>

## Q-SQL-WIN-001 — Top Products by Revenue with a Category Threshold

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-win-001)

### 1. Clarify the business rule

Aggregate sales to one row per product first. Then calculate each category's total revenue across its products. Exclude products below 10% of that category total. Finally rank the eligible products within each category and keep the top three.

The threshold is:

`product_revenue >= 0.10 * category_revenue`

The question says “less than 10%” is excluded, so exactly 10% remains eligible.

### 2. Example data

Schema:

```sql
CREATE TABLE products (
    product_id   INT PRIMARY KEY,
    product_name VARCHAR(100),
    category_id  INT
);

CREATE TABLE sales (
    sale_id    INT PRIMARY KEY,
    product_id INT,
    quantity   INT,
    unit_price DECIMAL(10, 2)
);
```

Sample rows:

```sql
INSERT INTO products VALUES
    (1, 'A', 10), (2, 'B', 10), (3, 'C', 10),
    (4, 'D', 10), (5, 'E', 20), (6, 'F', 20);

INSERT INTO sales VALUES
    (101, 1, 10, 10.00),  -- A = 100
    (102, 2,  5, 10.00),  -- B = 50
    (103, 3,  2, 10.00),  -- C = 20
    (104, 4,  1, 10.00),  -- D = 10
    (105, 5,  8, 10.00),  -- E = 80
    (106, 6,  2, 10.00);  -- F = 20
```

Category 10 revenue is 180. Its 10% threshold is 18, so A, B, and C qualify while D is excluded. Category 20 revenue is 100; E and F qualify. The expected output is:

| category_id | product_id | product_name | revenue | category_revenue | product_rank |
|---:|---:|---|---:|---:|---:|
| 10 | 1 | A | 100.00 | 180.00 | 1 |
| 10 | 2 | B | 50.00 | 180.00 | 2 |
| 10 | 3 | C | 20.00 | 180.00 | 3 |
| 20 | 5 | E | 80.00 | 100.00 | 1 |
| 20 | 6 | F | 20.00 | 100.00 | 2 |

### 3. Example query

```sql
WITH product_revenue AS (
    SELECT
        p.category_id,
        p.product_id,
        p.product_name,
        SUM(s.quantity * s.unit_price) AS revenue
    FROM products AS p
    JOIN sales AS s
      ON s.product_id = p.product_id
    GROUP BY
        p.category_id,
        p.product_id,
        p.product_name
),
category_totals AS (
    SELECT
        category_id,
        SUM(revenue) AS category_revenue
    FROM product_revenue
    GROUP BY category_id
),
eligible_products AS (
    SELECT
        pr.*,
        ct.category_revenue
    FROM product_revenue AS pr
    JOIN category_totals AS ct
      ON ct.category_id = pr.category_id
    WHERE pr.revenue >= 0.10 * ct.category_revenue
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY category_id
            ORDER BY revenue DESC, product_id
        ) AS product_rank
    FROM eligible_products
)
SELECT
    category_id,
    product_id,
    product_name,
    revenue,
    category_revenue,
    product_rank
FROM ranked
WHERE product_rank <= 3
ORDER BY category_id, product_rank;
```

This version uses `ROW_NUMBER` to return at most three rows per category. The secondary `product_id` ordering makes the result deterministic when revenues tie.

### 4. Why aggregate before ranking?

The ranking must operate on one row per product. Ranking raw sales rows would rank individual transactions, not products. The category denominator must be computed from the same product-level revenue population used by the threshold.

A common bug is joining a product to multiple dimension or tag rows before aggregating sales. That can multiply each sale and inflate revenue. Aggregate at the correct grain or ensure dimension joins are one-to-one.

### 5. Tie semantics

- `ROW_NUMBER`: at most three products; ties are broken by the explicit secondary key.
- `RANK`: ties share rank and can cause more than three rows to be returned.
- `DENSE_RANK`: ties share rank without gaps; can also return more than three rows.

The interviewer should ask which business rule is intended. “Top three products” is ambiguous when ties exist.

### 6. Zero-sales products

The inner join excludes products with no sales. If the requirement is to include them, use a `LEFT JOIN` and `COALESCE(SUM(...), 0)`. Be aware that a category with zero total revenue makes a percentage threshold undefined; specify whether such categories should return no rows or follow a separate rule.

### 7. Validation

- Compare total product revenue to total eligible sales revenue before the threshold.
- Check category totals against an independent aggregation of the sales fact.
- Test exact 10%, just below 10%, tied ranks, no sales, NULL prices/quantities, and categories with fewer than three eligible products.
- Confirm whether refunds/negative sales should reduce revenue.

### Evaluation

A strong candidate explains grain, join cardinality, threshold order, tie semantics, and independent reconciliation—not merely the syntax of window functions.

<a id="q-sql-win-002"></a>

## Q-SQL-WIN-002 — Deduplicate Records Using Business Rules

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-win-002)

### Expected approach

First define what “latest” means. A robust ordering might prioritize:

1. Source update timestamp (business recency).
2. Source priority (trusted source precedence).
3. Ingestion timestamp (arrival recency as a tie-breaker).
4. A stable unique event ID (deterministic final tie-breaker).

Example:

```sql
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY
                source_updated_at DESC NULLS LAST,
                source_priority ASC,
                ingested_at DESC,
                event_id DESC
        ) AS rn
    FROM customer_changes
)
SELECT *
FROM ranked
WHERE rn = 1;
```

The precise NULL ordering and priority direction depend on the database and business rules. Make them explicit.

### Important subtleties

- Arrival order is not necessarily business-event order. A late-arriving older update must not overwrite a newer source state.
- A delete event is data. Do not filter tombstones before determining the latest state.
- A tie without a stable final ordering can produce nondeterministic results.
- Deduplication across a single batch is not the same as deduplication across all historical data. Incremental pipelines need durable keys/checkpoints or a target-side merge strategy.

### Evaluation

Strong answers start by clarifying the source-of-truth ordering. Weak answers use `MAX(timestamp)` and then join back without handling ties, duplicates, or tombstones.

<a id="q-sql-trans-001"></a>

## Q-SQL-TRANS-001 — NULL Semantics and Anti-Joins

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-trans-001)

### Why NOT IN is surprising

SQL uses three-valued logic: a comparison can be TRUE, FALSE, or UNKNOWN. If a `NOT IN` subquery contains NULL, a non-matching value can yield UNKNOWN rather than TRUE, and the row is filtered out by the WHERE clause.

Potentially unsafe:

```sql
SELECT c.customer_id
FROM customers c
WHERE c.customer_id NOT IN (
    SELECT b.customer_id
    FROM blocked_customers b
);
```

If `blocked_customers.customer_id` contains NULL, this may return no rows.

### Safer formulation

```sql
SELECT c.customer_id
FROM customers c
WHERE NOT EXISTS (
    SELECT 1
    FROM blocked_customers b
    WHERE b.customer_id = c.customer_id
);
```

This expresses the anti-match directly. If `c.customer_id` itself is NULL, equality does not match; decide explicitly whether such customer rows should be retained.

A `LEFT JOIN` anti-join is another option:

```sql
SELECT c.customer_id
FROM customers c
LEFT JOIN blocked_customers b
  ON b.customer_id = c.customer_id
WHERE b.customer_id IS NULL;
```

This is safe when the tested right-side column is guaranteed non-NULL for matched rows (typically the join key itself if the join requires equality and the key is non-NULL). Be careful if testing an unrelated nullable column.

### Performance

Do not claim `NOT EXISTS` is universally faster. Optimizers may transform equivalent formulations into similar anti-join plans. Inspect the execution plan, data distribution, indexes/partition pruning, and actual runtime.

### Evaluation

Strong candidates explain UNKNOWN, NULL behavior on both sides, and why correctness comes before stylistic preference.


<a id="q-sql-scd-001"></a>

## Q-SQL-SCD-001 — Build SCD Type 2 History from Out-of-Order Events

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-scd-001)

### 1. Define event semantics before writing SQL

Assume for this example:
- `event_ts` is the business-effective time, not arrival time.
- `event_id` is unique and stable.
- For conflicting events at the same customer and effective timestamp, the source contract defines a precedence rule. The example uses latest ingestion time, then event ID, solely as a deterministic illustrative policy.
- Consecutive identical statuses are not separate Type 2 changes.
- Intervals are half-open: `[valid_from, valid_to)`. A record is valid at its start and no longer valid at its end.

If the business has a different conflict rule, implement that rule explicitly. A deterministic tie-breaker is necessary but does not by itself make the chosen winner business-correct.

### 2. Example event history

| customer_id | status | event_ts | ingested_at | event_id |
|---:|---|---|---|---|
| 10 | NEW | 2026-01-01 09:00 | 2026-01-01 09:02 | e1 |
| 10 | NEW | 2026-01-03 09:00 | 2026-01-03 09:01 | e2 |
| 10 | ACTIVE | 2026-01-02 09:00 | 2026-01-04 12:00 | e3 |
| 10 | CLOSED | 2026-01-04 09:00 | 2026-01-04 09:01 | e4 |

The event for ACTIVE arrived late, but its effective time is earlier than the January 3 NEW event and the January 4 CLOSED event. The correct effective sequence is NEW, ACTIVE, NEW, CLOSED. The January 3 NEW event is a real transition back from ACTIVE to NEW, so it must create a new version even though NEW appeared earlier. Only consecutive events with the same tracked state are compressed into one Type 2 version.

### 3. SQL pattern

The following is ANSI-style SQL; timestamp syntax and null-safe comparison may need adjustment for the target database.

~~~sql
WITH one_event_per_effective_time AS (
    SELECT
        customer_id,
        status,
        event_ts,
        ingested_at,
        event_id,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id, event_ts
            ORDER BY ingested_at DESC, event_id DESC
        ) AS same_time_rank
    FROM customer_events
),
ordered_events AS (
    SELECT
        customer_id,
        status,
        event_ts,
        event_id,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY event_ts, event_id
        ) AS event_rank,
        LAG(status) OVER (
            PARTITION BY customer_id
            ORDER BY event_ts, event_id
        ) AS previous_status
    FROM one_event_per_effective_time
    WHERE same_time_rank = 1
),
actual_changes AS (
    SELECT
        customer_id,
        status,
        event_ts AS valid_from
    FROM ordered_events
    WHERE event_rank = 1
       OR status <> previous_status
       OR (status IS NULL AND previous_status IS NOT NULL)
       OR (status IS NOT NULL AND previous_status IS NULL)
),
intervals AS (
    SELECT
        customer_id,
        status,
        valid_from,
        LEAD(valid_from) OVER (
            PARTITION BY customer_id
            ORDER BY valid_from
        ) AS valid_to
    FROM actual_changes
)
SELECT
    customer_id,
    status,
    valid_from,
    valid_to,
    CASE WHEN valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM intervals
ORDER BY customer_id, valid_from;
~~~

The example uses an explicit null-aware comparison and a separate `event_rank` to distinguish the first event from a real transition out of a NULL status. This avoids treating every row after a NULL status as a first row. If multiple tracked attributes define the dimension state, compare the complete tracked attribute set or a stable canonical hash of those attributes.

### 4. Why LEAD alone is insufficient

Applying LEAD directly to raw events creates an interval for every event, including duplicate deliveries and repeated states. It can also choose an arbitrary winner for same-time events. First establish one canonical event per business-effective instant, then order by effective time, then compress consecutive unchanged states, and only then use LEAD to derive interval ends.

### 5. Late-arriving events and repair

A late event can split an existing interval or change the state sequence for all later intervals for that customer. For example, a late ACTIVE event effective on January 2 must split the previous NEW interval and precede the CLOSED interval.

A robust incremental process should:
1. Identify affected customer keys and the earliest changed effective timestamp.
2. Re-read/reconcile all relevant events for those keys from that point (often with a preceding boundary event to establish prior state).
3. Recompute the ordered and compressed state history for affected keys.
4. Replace or merge the affected target intervals transactionally where possible.
5. Validate no overlaps, unexpected gaps, or multiple current rows.
6. Commit the repaired history and record the processed event/batch identity.

A simple append-only MERGE on current rows is not enough if a late event changes historical boundaries. The process must update neighboring intervals as well.

### 6. Idempotency and validation

Use stable event IDs to deduplicate deliveries and a durable processing boundary. Reprocessing the same event set should produce the same intervals. Test:
- duplicate event delivery;
- two different events at the same effective timestamp;
- repeated consecutive states;
- NULL state transitions;
- out-of-order arrival;
- late event that splits an existing interval;
- delete and reactivation semantics;
- exactly one current row per active customer;
- no interval where `valid_to <= valid_from`;
- no overlap between consecutive intervals.

### 7. Evaluation signals

- **Weak:** Uses LEAD on raw events and assumes arrival order equals business order.
- **Competent:** Orders by effective timestamp and derives `valid_to` with LEAD.
- **Strong:** Deduplicates same-time events, compresses unchanged states, and uses deterministic tie-breaking.
- **Exceptional:** Explains late-arrival repair, affected-key recomputation, transactional publication, null semantics, and idempotent replay.

**Red flags:** using ingestion timestamp as business-effective time without justification; silently discarding tombstones; or claiming LEAD alone solves late-arriving SCD2 history.

<a id="q-sql-win-003"></a>
## Q-SQL-WIN-003 — Running Totals, LAG/LEAD, and Frequency Ranking

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-win-003)

### Running total

```sql
SELECT customer_id, order_id, order_date, amount,
       SUM(COALESCE(amount, 0)) OVER (
           PARTITION BY customer_id
           ORDER BY order_date, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_amount
FROM orders
ORDER BY customer_id, order_date, order_id;
```

The unique order_id resolves same-date ties. The explicit ROWS frame accumulates physical rows. RANGE frames operate on ordering values/peer groups and can give same-date peers the same cumulative result. COALESCE(amount,0) is a business choice, not a universal NULL policy.

### LAG/LEAD and frequency

```sql
SELECT customer_id, order_id, order_date, amount,
       LAG(amount) OVER (PARTITION BY customer_id ORDER BY order_date, order_id) AS previous_amount,
       LEAD(amount) OVER (PARTITION BY customer_id ORDER BY order_date, order_id) AS next_amount
FROM orders;
```

The first/last row in each partition has no previous/next row and returns NULL unless a default is supplied. This boundary NULL is distinct from a NULL amount in the source.

```sql
WITH frequencies AS (
    SELECT value, COUNT(*) AS frequency
    FROM source_table
    WHERE value IS NOT NULL
    GROUP BY value
),
ranked AS (
    SELECT *, DENSE_RANK() OVER (ORDER BY frequency DESC) AS frequency_rank
    FROM frequencies
)
SELECT value, frequency
FROM ranked
WHERE frequency_rank <= 3
ORDER BY frequency DESC, value;
```

DENSE_RANK returns all ties at the third rank and may return more than three values. ROW_NUMBER with a stable secondary ordering returns exactly three. Remove the NULL filter if NULL is a category to be counted.

### Evaluation and tests

Test duplicate dates, tied frequencies, NULL values, one-row partitions, and empty inputs. Strong candidates clarify exactly-N versus top-N-ranks and make frame, tie, and NULL policies explicit.

<a id="q-sql-agg-001"></a>
## Q-SQL-AGG-001 — ROLLUP, GROUPING, and Large-Scale Subtotal Performance

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-agg-001)

### Schema and sample data

```sql
CREATE TABLE sales(department VARCHAR(40), product VARCHAR(40), revenue DECIMAL(12,2));
INSERT INTO sales VALUES
('Electronics','Laptop',2000),('Electronics','Tablet',1500),
('Grocery','Vegetables',500),('Grocery','Fruits',700),('Grocery',NULL,100);
```

### Query

```sql
SELECT department, product, SUM(revenue) AS total_revenue,
       GROUPING(department) AS department_rolled_up,
       GROUPING(product) AS product_rolled_up
FROM sales
GROUP BY ROLLUP(department, product)
ORDER BY GROUPING(department), department, GROUPING(product), product;
```

### Expected logical output

| department | product | total_revenue | GROUPING(department) | GROUPING(product) |
|---|---|---:|---:|---:|
| Electronics | Laptop | 2000 | 0 | 0 |
| Electronics | Tablet | 1500 | 0 | 0 |
| Electronics | NULL | 3500 | 0 | 1 |
| Grocery | NULL | 100 | 0 | 0 |
| Grocery | Fruits | 700 | 0 | 0 |
| Grocery | Vegetables | 500 | 0 | 0 |
| Grocery | NULL | 1300 | 0 | 1 |
| NULL | NULL | 4800 | 1 | 1 |

The Grocery NULL detail and Grocery subtotal are different rows: GROUPING(product)=0 identifies the real source NULL; 1 identifies the generated subtotal.

### Reasoning and performance

ROLLUP(department, product) is equivalent to grouping sets (department, product), (department), and (). It produces detail groups, department subtotals, and a grand total—not every possible combination. CUBE produces all combinations; GROUPING SETS specifies exact combinations. GROUPING_ID encodes the rolled-up state of several expressions in one value; bit ordering is dialect-specific.

ROLLUP does not inherently multiply raw input into a Cartesian product. It adds aggregation levels. Cost depends on input scan, number and cardinality of grouping sets, sort/hash aggregation state, memory, spill, and data distribution. HAVING may reduce returned rows but should not be assumed to avoid computing those grouping levels. Push selective predicates before aggregation where semantically valid, use partition pruning when predicates align with physical layout, pre-aggregate or maintain summary tables for repeated workloads when freshness allows, and inspect actual plans/profiles for scans, exchanges, aggregation, spill, skew, and cardinality-estimation errors. Indexes are not a universal answer for full-table analytics.

**Evaluation:** Weak candidates classify all NULLs as subtotals or claim exponential raw-row growth. Strong candidates explain grouping-set cardinality, genuine NULLs, plan evidence, and pre-aggregation trade-offs. Syntax and plan details vary by database.

<a id="q-sql-win-004"></a>

## Q-SQL-WIN-004 — Daily Sales, Month-to-Date Running Totals, and Order Contribution

[Back to question](../questions/01-analytical-sql-and-window-functions.md#q-sql-win-004)

### 1. Grain and calculation order

The requested output is at **order grain** (one output row per order), but the MTD calculation is defined at **daily grain**.

1. Aggregate orders to one row per date to calculate daily sales.
2. Calculate the MTD sum over those daily rows, partitioned by calendar month and ordered by date.
3. Calculate the monthly denominator.
4. Join daily metrics and monthly totals back to order rows to calculate each order's percentage.

A running sum directly over order rows advances after each order, not once per day. Orders sharing a date would receive different intermediate values. That is not the required daily MTD metric.

### 2. Query

This example uses `DATE_TRUNC('MONTH', ...)`, supported by several analytical databases (including Snowflake and PostgreSQL). Adapt date-truncation and bind-parameter syntax to the target SQL dialect.

```sql
WITH filtered_orders AS (
    SELECT order_id, order_date, customer_id, amount,
           DATE_TRUNC('MONTH', order_date) AS month_start
    FROM orders
    WHERE order_date >= :start_date
      AND order_date <  :end_date
),
daily_sales AS (
    SELECT month_start, order_date, SUM(amount) AS daily_sales
    FROM filtered_orders
    GROUP BY month_start, order_date
),
daily_metrics AS (
    SELECT month_start, order_date, daily_sales,
           SUM(daily_sales) OVER (
               PARTITION BY month_start
               ORDER BY order_date
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS mtd_sales
    FROM daily_sales
),
monthly_totals AS (
    SELECT month_start, SUM(daily_sales) AS monthly_sales
    FROM daily_sales
    GROUP BY month_start
)
SELECT
    o.order_id,
    o.order_date,
    o.customer_id,
    o.amount,
    d.daily_sales,
    d.mtd_sales,
    CAST(100.0 * o.amount / NULLIF(m.monthly_sales, 0) AS DECIMAL(9,2))
        AS order_month_pct
FROM filtered_orders AS o
JOIN daily_metrics AS d
  ON d.month_start = o.month_start
 AND d.order_date = o.order_date
JOIN monthly_totals AS m
  ON m.month_start = o.month_start
ORDER BY o.order_date, o.order_id;
```

January's monthly total is 500.00 and February's is also 500.00. January MTD progresses 300.00, 450.00, 500.00; February restarts at 400.00. The percentage is order amount divided by its month's total, multiplied by 100.

The output is one row per order. Daily and MTD values repeat for orders on the same date. For a daily report, select from `daily_metrics` directly without joining back to orders.

### 3. Correctness decisions and edge cases

- **Complete-month denominator:** The date filter must include every date in each month whose total is required. For January, use January 1 inclusive to February 1 exclusive. A January 10–20 filter yields only the selected interval's total. If the display period is partial but the denominator must be the full month, derive monthly totals from a separate full-month scan or maintained monthly aggregate.
- **NULL amount:** This example assumes non-NULL amounts. SUM ignores NULL, but the order-level percentage becomes NULL. Define whether NULL amounts are invalid and quarantined or have an explicit meaning; do not silently coalesce them.
- **Refunds/negative amounts:** Negative amounts produce negative contributions and net sales. Gross sales require a separate business rule.
- **Zero monthly net sales:** `NULLIF(monthly_sales, 0)` prevents division by zero and returns NULL percentage. The business may instead require a status such as UNDEFINED.
- **Precision:** Keep money in DECIMAL/NUMERIC, not floating point. Choose precision/scale for the expected volume and database.
- **Uniqueness/grain:** If an order has multiple lines, first aggregate to order grain or include the correct line-level key. Duplicate order identifiers can multiply output rows.

### 4. Daily-only result

For one row per date, return `daily_metrics` directly. No order-level join is needed.

### 5. Optimizing for 500 million rows

There is no universal best index or partition key. Establish the date range, latency/freshness SLA, concurrency, storage format, engine, and whether order-level detail is required.

**Reduce data scanned**
- Filter on the stored `order_date` using a half-open range (`>= start`, `< end`). Avoid wrapping the filtered column in DATE_TRUNC in the WHERE clause, which can inhibit pruning or index access in some engines.
- Partition or organize by order_date when date-range filtering dominates and the engine can prune those partitions/micro-partitions. Select granularity based on volume and platform guidance; too many tiny partitions add metadata and maintenance overhead.
- Project only required columns. Columnar storage can skip unrelated columns.
- For recurring recent-period reporting, consider summaries while retaining a correct path for backfills and history.

**Reduce rows before windowing**
- Aggregate to one row per date before the MTD window. This reduces window input from potentially hundreds of millions of orders to the number of dates in the requested range.
- The order-level output still requires order-level rows. If consumers only need daily reporting, return daily grain and avoid expanding back to order grain.
- For frequent order-level percentage reporting, a maintained monthly/daily aggregate can supply the denominator, but detail orders still need reading unless stored in a suitable serving structure.

**Do not assume CTE materialization**
- Optimizers may inline, recompute, spool, or materialize CTEs. Here filtered_orders is referenced more than once. Inspect the actual plan to see whether the base scan is repeated.
- If repeated scans are expensive, benchmark a temporary/staging table or maintained aggregate. Include write/read cost, freshness, and maintenance.
- A daily aggregate table makes MTD calculation cheap, but its maintenance must handle late orders, corrections, deletes, and idempotent reruns.

**Inspect actual plan/profile**
- Confirm partition pruning and bytes/partitions scanned.
- Check hash/sort aggregation and spill.
- Inspect exchanges/shuffles, sorts, skew, memory pressure, and estimated versus actual row counts.
- Check whether CTEs are recomputed and whether joins preserve expected cardinality.
- Benchmark representative month ranges and concurrency; compare elapsed time, scanned bytes, spill, compute usage, and correctness.

A conventional B-tree index on order_date is not automatically the answer for a 500-million-row analytical scan. Its value depends on selectivity, engine, physical layout, and workload. Columnar warehouses may favor partition pruning, clustering, zone maps, or micro-partition pruning.

### 6. Reconciliation and tests

For each complete month, verify:
- Sum of daily_sales equals source monthly sales.
- Final MTD equals the month's total (when the result includes the final date with orders).
- Sum of order_month_pct is approximately 100%, subject to rounding and NULL/negative amount policy.
- Each order appears exactly once.
- Daily and MTD metrics are identical for all orders on the same date.

Test month boundaries, multiple orders per date, missing calendar dates, partial-month filters, NULLs, refunds, zero-net months, duplicate identifiers, and late-arriving corrections.

### 7. Evaluation signals

- **Weak:** Runs a cumulative SUM over order rows and calls it daily MTD; recommends an index without knowing the engine or inspecting a plan.
- **Competent:** Aggregates daily, then applies a month-partitioned window and calculates monthly contribution.
- **Strong:** Explains grain, month boundaries, NULL/refund/zero semantics, decimal precision, and why daily aggregation reduces window work.
- **Exceptional:** Distinguishes scanned input from output cardinality, reasons about CTE materialization and physical layout, proposes maintained aggregates with late-data recovery, and validates optimization using actual execution metrics.

---

## Progressive follow-up answers

This section follows the question order and numbering in the [question collection](../questions/01-analytical-sql-and-window-functions.md). The answers supplement the primary explanations above rather than repeat their full SQL solutions.

<a id="q-sql-win-001-follow-ups"></a>

### Q-SQL-WIN-001 — Follow-up answers

1. **Aggregate before or after the dimension join?** Aggregate sales to the required product grain before joining a dimension when the dimension contributes descriptive attributes and the aggregation does not depend on dimension history. For an SCD dimension, retain enough event/date grain to resolve the correct dimension version before rolling up.
2. **How can a join multiply revenue?** A one-to-many or many-to-many join duplicates each matching fact row. A product with two matching dimension rows causes its sales to be counted twice. Check dimension-key uniqueness and compare row counts and sums before and after the join.
3. **Which ranking function?** Use `ROW_NUMBER` for at most three deterministic rows, with a stable tie-breaker. Use `RANK` when ties share rank and gaps are meaningful; use `DENSE_RANK` when ties share rank without gaps. The latter two can return more than three rows.
4. **Include zero-sales products?** Start from `products`, left join sales, and aggregate `COALESCE(SUM(...), 0)`. Define how a category with zero total revenue is handled because a percentage-of-zero denominator is undefined.
5. **Inclusive 10% threshold?** Use `>= 0.10 * category_revenue`. The existing query already implements this: exactly 10% qualifies.
6. **Validate against source totals?** Independently aggregate the filtered sales fact by category and compare it with the sum of product-level revenue. Also test boundary values (below, exactly at, and above 10%), ties, zero-sales products, and duplicate dimension keys.

<a id="q-sql-win-002-follow-ups"></a>

### Q-SQL-WIN-002 — Follow-up answers

1. **Identical timestamps?** Define a business precedence rule and add stable tie-breakers such as source priority, source sequence, and immutable event ID. If two conflicting records remain indistinguishable, surface a data-quality conflict rather than silently choosing an arbitrary row.
2. **Later arrival with older source update?** Order by business/source update time first, not ingestion time. Ingestion time is useful for lineage and as a final tie-breaker, but must not make stale business state appear newer.
3. **Preserve tombstones?** Include delete events in deduplication and select the winning event before interpreting its operation. The resulting current state can be marked deleted or inactive; filtering tombstones before ranking can resurrect an older active record.
4. **Repeatable incremental batches?** Use a stable event/business key, deterministic ordering, durable checkpoints or watermarks, and an idempotent target-side merge. Reprocessing the same batch should not create duplicate state or change the winner; late events must trigger reconciliation of affected keys.

<a id="q-sql-trans-001-follow-ups"></a>

### Q-SQL-TRANS-001 — Follow-up answers

1. **Three-valued logic?** A predicate can evaluate to TRUE, FALSE, or UNKNOWN. Comparisons involving NULL commonly yield UNKNOWN, and a WHERE clause retains only TRUE rows.
2. **Non-NULL requirements for `NOT IN`?** For the usual anti-membership interpretation, both the outer comparison expression and every value returned by the subquery should be non-NULL. Otherwise NULL can make the predicate UNKNOWN. Prefer `NOT EXISTS` when nullable values are possible, while explicitly deciding how outer NULL keys should behave.
3. **Effect of duplicates?** Duplicates in the subquery do not change membership semantics for `NOT IN` or correlated `NOT EXISTS`; a duplicate matching row still means a match. A `LEFT JOIN` can multiply outer rows when the right side has duplicate matches, although the anti-filter removes matched rows; deduplicate when subsequent logic or non-equality joins make cardinality relevant.
4. **What to inspect before claiming speed?** Compare equivalent semantics and actual plans: anti-join/semi-join strategy, indexes or partition pruning, estimated versus actual cardinalities, join order, scanned rows/bytes, memory and spill, and measured runtime under comparable cache and concurrency conditions.

<a id="q-sql-scd-001-follow-ups"></a>

### Q-SQL-SCD-001 — Follow-up answers

1. **Why not apply `LEAD` to raw events?** Raw events may contain duplicates, conflicting same-time events, and repeated states that should not create versions. Resolve event identity and precedence, collapse same-time conflicts, and remove consecutive unchanged states before deriving interval ends.
2. **Deterministic same-time ordering?** Define domain precedence (for example, source priority or explicit source sequence) and then use a stable event ID. If the business cannot determine which conflicting event wins, quarantine the conflict or define a documented aggregation rule; a random physical row order is not acceptable.
3. **Repeated identical statuses?** Usually no new version is needed when the tracked Type 2 attributes have not changed. Compare the full set of Type 2 attributes, not just status, and retain raw events separately if auditability requires them.
4. **Open-ended `valid_to`?** It represents an interval with no known end yet, commonly encoded as NULL or a documented high-date sentinel. Queries must use one convention consistently and enforce at most one current row per business key.
5. **Repair after an older event arrives?** Recompute the affected customer's ordered event history and rebuild the impacted validity intervals, then atomically replace or merge the affected key's versions. Reconcile neighboring intervals so there are no gaps or overlaps; do not merely insert a late row without adjusting the next interval.
6. **Idempotent rerun?** Identify events by immutable event ID or source key, use deterministic ordering, and replace/reconcile the complete affected key range rather than append blindly. The same input set must produce the same version rows and keys.
7. **Deletes and reactivation?** Model deletion as an explicit state transition or tombstone with its own effective timestamp. A later reactivation starts a new version; do not erase prior history. Define whether deletion closes the dimension row or creates a deleted-state version.
8. **How to test?** Assert deterministic same-time resolution, no overlapping intervals, expected continuity where required, correct open-ended current row, unchanged-state suppression, and correct repairs after late events. Include deletes, reactivation, duplicate delivery, and rerunning the same batch.

<a id="q-sql-win-003-follow-ups"></a>

### Q-SQL-WIN-003 — Follow-up answers

1. **Why a unique tie-breaker?** Rows with equal ordering values otherwise have no guaranteed relative order. A unique key makes `ROW_NUMBER`, running calculations, and LAG/LEAD results repeatable.
2. **ROWS versus RANGE?** `ROWS` counts physical rows in the ordered partition. `RANGE` uses the ordering value and can treat peers with equal values as one logical range. With duplicate dates, a cumulative `RANGE` frame may include all same-date peers together, whereas `ROWS` advances row by row. Specify the frame explicitly and add a tie-breaker when row sequence is intended.
3. **LAG/LEAD at boundaries?** They return NULL when no preceding/following row exists unless a default expression is supplied. That NULL means “no row at that offset”, not necessarily a NULL value in the source row.
4. **All values tied at third frequency?** Count each non-NULL value, then filter using `RANK() OVER (ORDER BY frequency DESC) <= 3`. This returns all values whose competition rank is at most three; use `DENSE_RANK` if “top three distinct frequency levels” is the intended rule.
5. **Reset monthly?** Partition the running window by the customer and calendar month, for example `PARTITION BY customer_id, DATE_TRUNC('MONTH', order_date)`, and order by date plus a unique order key. The exact date-trunc syntax is dialect-specific.

<a id="q-sql-agg-001-follow-ups"></a>

### Q-SQL-AGG-001 — Follow-up answers

1. **Grouping sets for `ROLLUP(department, product)`?** It produces `(department, product)`, `(department)`, and `()` (grand total), in that hierarchy.
2. **Effect of column order?** ROLLUP is hierarchical and order-sensitive. `ROLLUP(department, product)` gives product detail within department, department subtotal, and grand total; reversing the columns creates a different hierarchy and subtotal levels.
3. **GROUPING versus GROUPING_ID?** `GROUPING(column)` flags whether that column was rolled up in the current grouping row (commonly 1 for generated subtotal NULL, 0 for a grouped value). `GROUPING_ID` combines flags for multiple expressions into a bitmask/integer; bit ordering is engine-defined/documented and should be checked for the target dialect.
4. **When CUBE or GROUPING SETS?** Use CUBE for all combinations of the specified dimensions when every subtotal combination is required. Use explicit GROUPING SETS for selected combinations, avoiding unnecessary subtotal work and output.
5. **Does HAVING remove grouping cost?** Not generally. HAVING filters groups after aggregation/grouping work; the engine may optimize some cases, but do not assume it avoids computing discarded grouping levels.
6. **Performance factors?** High cardinality increases group count and memory/shuffle pressure; skew creates oversized partitions; partition pruning and column projection reduce input scanned; pre-aggregation can reduce rows before expensive grouping. Inspect actual plan, scan volume, exchange/shuffle, aggregate strategy, spill, skew, and estimated versus actual rows. Benchmark the exact grouping sets and data distribution.

<a id="q-sql-win-004-follow-ups"></a>

### Q-SQL-WIN-004 — Follow-up answers

1. **Why partition MTD by month, not customer?** The requested daily and month-to-date totals are across all customers. Partitioning by customer would produce customer-level MTD and change the metric. Add customer only if the business definition asks for customer-level totals.
2. **What is wrong with a running sum over orders?** It produces an order-by-order cumulative value, not a daily total repeated for every order on that date. To produce daily MTD, first aggregate to one row per date, apply the running window over dates, then join the daily result back to orders if order-level output is required.
3. **Refunds, negatives, NULLs, zero net month?** Define whether refunds are signed negative amounts or separate measures, and whether contribution uses net or gross sales. Decide whether NULL amount means unknown (exclude/flag) or zero (only if contractually justified). Use `NULLIF(month_total, 0)` for the percentage denominator and return NULL or a documented alternative for zero-net months; negative net totals require an explicit business definition because percentages may be unintuitive.
4. **Partial-month report, full-month denominator?** Separate the display-period filter from the denominator scope. Compute monthly totals over the full calendar month (or join to a precomputed complete-month aggregate), while restricting returned order rows to the requested date range. Avoid calculating the denominator only from the filtered subset.
5. **One row per date?** Return the daily aggregate and its month-partitioned cumulative sum directly; do not join the results back to order detail.
6. **500-million-row tuning?** Filter the required date range and statuses early, project only needed columns, and exploit suitable date partitioning/physical pruning. Aggregate to date before the MTD window. Inspect scanned bytes/partitions, shuffle/exchange, sort, aggregation strategy, skew, spill, repeated CTE scans, and actual versus estimated rows. Tune partitions/clustering or warehouse resources only after identifying the bottleneck.
7. **Partitioning, clustering, aggregates, materialized views?** Date partitioning or clustering can improve selective time access but may add small-file, metadata, or maintenance overhead. A daily aggregate reduces repeated scan and window work when consumers need daily/MTD metrics, but must handle late arrivals, corrections, deletes, and freshness SLAs. Materialized-view support and refresh behavior vary by engine; validate eligibility and maintenance cost for the chosen platform.
8. **Reconciliation?** Check that daily totals sum to source totals for the same scope, each order appears once, all same-date orders share the same daily and MTD values, the final MTD equals the full month total when the full month is represented, and order contributions sum to approximately 100% under the chosen NULL/refund/rounding policy. Test month boundaries and partial-month filters separately.
