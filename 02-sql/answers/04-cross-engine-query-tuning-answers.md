# Cross-Engine SQL Query Tuning — Detailed Answers

<a id="q-sql-tune-001"></a>

## Q-SQL-TUNE-001 — Rank Products by Monthly Category Revenue and Optimize the Query

[Back to question](../questions/04-cross-engine-query-tuning.md#q-sql-tune-001)

### 1. What the question tests

This is not just a window-function exercise. It tests whether the candidate can preserve the business grain, avoid join fan-out, order filtering and ranking correctly, write portable analytical SQL, and reason from actual execution evidence in two different engines.

The intended output grain is one row per **month, category, and eligible product**. The source fact grain is one row per sale. The product dimension is assumed to have exactly one applicable row per product for this exercise.

### 2. Shared SQL solution

The following query uses syntax supported by Spark SQL and Snowflake. In both engines, `DATE_TRUNC('MONTH', sale_date)` identifies the month; the cast normalizes the result to a DATE. The date range is a half-open interval, which is suitable for pruning and avoids end-of-day timestamp boundary errors if the source column later becomes a timestamp.

```sql
WITH product_month_revenue AS (
    SELECT
        CAST(DATE_TRUNC('MONTH', s.sale_date) AS DATE) AS month_start,
        s.product_id,
        SUM(CAST(s.quantity AS DECIMAL(18, 2)) * s.unit_price) AS product_revenue
    FROM fact_sales AS s
    WHERE s.sale_date >= DATE '2025-01-01'
      AND s.sale_date <  DATE '2025-02-01'
      AND s.sale_status = 'COMPLETED'
    GROUP BY
        CAST(DATE_TRUNC('MONTH', s.sale_date) AS DATE),
        s.product_id
),
product_category_revenue AS (
    SELECT
        r.month_start,
        p.category_id,
        p.category_name,
        p.product_id,
        p.product_name,
        r.product_revenue
    FROM product_month_revenue AS r
    INNER JOIN dim_product AS p
        ON p.product_id = r.product_id
),
category_totals AS (
    SELECT
        month_start,
        category_id,
        category_name,
        product_id,
        product_name,
        product_revenue,
        SUM(product_revenue) OVER (
            PARTITION BY month_start, category_id
        ) AS category_revenue
    FROM product_category_revenue
),
eligible_products AS (
    SELECT
        month_start,
        category_id,
        category_name,
        product_id,
        product_name,
        product_revenue,
        category_revenue,
        CAST(
            100 * product_revenue / NULLIF(category_revenue, 0)
            AS DECIMAL(9, 2)
        ) AS contribution_pct
    FROM category_totals
    WHERE product_revenue >= category_revenue * 0.10
),
ranked_products AS (
    SELECT
        month_start,
        category_id,
        category_name,
        product_id,
        product_name,
        product_revenue,
        category_revenue,
        contribution_pct,
        ROW_NUMBER() OVER (
            PARTITION BY month_start, category_id
            ORDER BY product_revenue DESC, product_id ASC
        ) AS product_rank
    FROM eligible_products
)
SELECT
    month_start,
    category_name,
    product_name,
    product_revenue,
    category_revenue,
    contribution_pct,
    product_rank
FROM ranked_products
WHERE product_rank <= 3
ORDER BY month_start, category_name, product_rank;
```

For a production query, replace the literal date boundaries with parameters or a controlled reporting-period input. Keep the predicate directly on `sale_date`; do not write `DATE_TRUNC('MONTH', sale_date) = ...` in the filter when a half-open range can express the same period more clearly.

**Portability boundary:** This is a shared Spark SQL/Snowflake query, not a promise that every SQL warehouse accepts identical syntax. Other engines may differ in date literals, date-truncation signatures, decimal precision rules, or parameter binding. Keep those differences in a thin dialect/parameter layer rather than duplicating the business logic.

### 3. Why the query is structured this way

**Step 1 — Filter the fact table early.**  
The date and status predicates reduce the input before aggregation. A direct range on the stored date column gives the optimizer an opportunity to prune date partitions or micro-partitions. Selecting only the required columns also helps columnar engines avoid reading unused data.

**Step 2 — Aggregate before joining dimensions.**  
The first CTE reduces potentially hundreds of millions of sale rows to at most one row per month/product in the requested range. The dimension join then processes this smaller result rather than the raw fact rows. This is valid because the report only needs product attributes after revenue has been computed.

This ordering does not excuse a non-unique dimension. If `dim_product` has two rows for one `product_id`, each aggregated product row is duplicated and category totals become inflated. Validate uniqueness or use the correct effective-dated join for an SCD dimension.

**Step 3 — Calculate the denominator at the required grain.**  
The window partition `(month_start, category_id)` produces the category's total revenue for each month. The product-level rows remain available, so the query can calculate each product's share without another raw fact scan.

**Step 4 — Apply the eligibility threshold before ranking.**  
The requirement says “top three products among products that contribute at least 10%.” Therefore the threshold is applied before `ROW_NUMBER`. If ranking occurs first and the threshold is applied afterward, an ineligible product can consume one of the three rank positions, leaving fewer than three eligible products in the result.

The exact comparison uses unrounded values. Filtering on a displayed, rounded percentage can incorrectly include or exclude a product near 10%.

**Step 5 — Make the top-three rule deterministic.**  
`ROW_NUMBER` returns at most three rows per month/category. The secondary ordering by `product_id` makes ties reproducible. If the business instead wants every product tied at third place, use `RANK` or `DENSE_RANK` and explicitly accept that more than three rows may be returned.

### 4. Expected calculation

For Electronics:

- Laptop: 1,000 + 500 = 1,500.
- Phone: 2 × 300 = 600.
- Headphones: 300.
- Camera: 20 + 50 = 70.
- Category total: 2,470.
- Threshold: 247. Camera is below the threshold (70 / 2,470 = 2.83%) and is removed.

For Furniture:

- Chair: 200 + 100 = 300.
- Desk: 500.
- Lamp: 100.
- Sofa: 100.
- Category total: 1,000.
- Threshold: 100. Lamp and Sofa both meet the threshold exactly. They tie on revenue, so product_id 203 ranks before 204. The top-three limit returns Desk, Chair, and Lamp.

The cancelled Laptop sale of 900 is not included because the fact filter only accepts `COMPLETED` rows.

### 5. Tuning in PySpark SQL

The query can be submitted as a SQL string through `spark.sql(query)`. The important tuning decisions are physical, not merely syntactic.

**Storage and scan**
- Store the fact data in a columnar format such as Parquet or an appropriate lakehouse table format.
- If queries commonly filter by date, organize the table so date predicates can prune data. Partitioning by date may help, but choose granularity from actual volume and file sizes; high-cardinality or excessively fine partitions create metadata and small-file overhead.
- Keep the date predicate sargable: `sale_date >= ... AND sale_date < ...`.
- Project only `sale_date`, `product_id`, `quantity`, `unit_price`, and `sale_status` from the fact scan.

**Join**
- The product dimension is described as small. Spark may broadcast it, avoiding a large shuffle join. Confirm its size and inspect the plan before adding a `BROADCAST` hint.
- A hint can be harmful if the dimension is larger than expected or if concurrent tasks create memory pressure. Check broadcast size, executor memory, and whether the join is actually the dominant cost.

**Aggregation and windows**
- Grouping by month and product requires data exchange unless the data is already suitably distributed. Inspect the shuffle volume, number of partitions, aggregation strategy, and spill.
- The category window requires rows for a category/month to be co-located and ordered as required by the window implementation. Since the aggregation has already reduced the row count to product/month grain, this is usually much cheaper than windowing over raw sales.
- Avoid assuming that increasing `spark.sql.shuffle.partitions` always improves performance. Too few partitions can create large tasks; too many can create scheduling overhead and small outputs.
- Adaptive Query Execution can improve some runtime decisions, including shuffle partition coalescing and skew handling where applicable. Confirm the effective configuration and final adaptive plan rather than assuming AQE fixes every bottleneck.

**Diagnostics**
- Use `EXPLAIN FORMATTED` and the Spark UI.
- Verify partition filters and files read.
- Inspect scan bytes, task duration distribution, shuffle read/write, spill, skewed tasks, broadcast size, and executor memory/GC.
- Compare estimated and actual row counts where available. A large difference can indicate stale statistics or unexpected data distribution.

Illustrative invocation:

```python
query = """<the shared SQL query>"""
result = spark.sql(query)
result.explain(mode="formatted")
```

The placeholder above represents the SQL text in section 2; it is not executable SQL by itself.

### 6. Tuning in Snowflake

Snowflake uses a different execution and storage architecture, so do not transfer Spark tuning settings to it.

- Keep the direct date range predicate so Snowflake can use micro-partition metadata for pruning.
- Use Query Profile to inspect partitions scanned versus total partitions, bytes scanned, rows flowing through operators, join behavior, aggregation/window cost, and local or remote spill.
- Check whether the query is scan-bound, aggregation-bound, spilling, or competing with other workloads before resizing the virtual warehouse.
- Consider clustering only when repeated workload evidence shows poor pruning on a very large table and the expected benefit justifies clustering cost and maintenance. Do not cluster automatically on every filter column.
- Consider a maintained monthly/product aggregate when the same aggregation is repeatedly requested and freshness requirements permit it. Include refresh cost, late-arriving data, corrections, and backfill behavior.
- Separate workload/concurrency problems from single-query inefficiency. A larger warehouse may reduce elapsed time but increases credit consumption; benchmark cost and latency together.

### 7. What “same query” does and does not mean

The business logic and query text are shared between Spark SQL and Snowflake in this exercise. The physical plan is not shared:

- Spark SQL compiles to Spark's logical and physical plans and executes distributed tasks across executors.
- Snowflake compiles the statement into its own distributed execution plan and runs it on a virtual warehouse.

The candidate should explain each engine using its own evidence: Spark plan/UI metrics versus Snowflake Query Profile. A claim such as “the query is faster because I added an index” is not a valid cross-engine tuning explanation.

### 8. Correctness, edge cases, and tests

Validate the following before benchmarking:

1. **Dimension uniqueness:** one applicable product row per product ID. Check duplicates and orphan fact product IDs.
2. **Join cardinality:** compare the number of product/month aggregate rows before and after the dimension join; unexpected growth indicates fan-out.
3. **Status semantics:** confirm which statuses count as revenue. Refunds, returns, and reversals need an explicit signed-revenue rule.
4. **NULLs:** define treatment of NULL quantity, price, product ID, and status. Do not silently convert unknown values to zero without a business rule.
5. **Zero/negative category totals:** if net revenue can be zero or negative, a 10% contribution threshold may not express the intended business meaning. Define whether the denominator is gross sales, net sales, or positive sales only.
6. **Boundary:** exactly 10% is included because the predicate is `>=`.
7. **Ties:** repeated runs produce the same order because `product_id` is a stable tie-breaker.
8. **Reconciliation:** sum of product revenue by category/month equals the filtered fact revenue for that category/month, assuming all products map to exactly one category.
9. **Time boundary:** test the first and last included dates and the first excluded date.
10. **Late data:** if aggregates are persisted, reruns must replace/recompute affected product/month keys or apply an idempotent delta process; blind append will double-count.

Benchmark representative date ranges and data distributions. Compare results first, then compare elapsed time, bytes/partitions scanned, shuffle/spill, compute consumption, and concurrency behavior. Do not accept a faster query that changes the result.

<a id="q-sql-tune-001-follow-ups"></a>

### 9. Q-SQL-TUNE-001 — Progressive follow-up answers

**Q1 — Duplicate product dimension rows:** Run a grouped uniqueness check on `product_id` and investigate the source of duplicates. If the table is SCD2, do not arbitrarily select a current row for historical sales; join by the sale's effective timestamp using a non-overlapping validity interval.

**Q2 — SCD2 dimension:** Join the aggregated fact by `product_id` and the sale period only if aggregation retains sufficient time grain to identify the correct dimension version. If product category can change within a month, aggregate by sale date (or the dimension validity boundary) before applying the effective-dated dimension mapping. The simple monthly product aggregate is not sufficient when a product can belong to different categories during the month.

**Q3 — Rounded percentage:** Rounding is for presentation. Use the original numeric revenue values for threshold comparisons to avoid precision-boundary errors.

**Q4 — Rows versus bytes:** Pre-aggregation reduces the number of rows sent into joins/windows. Storage pruning and column projection reduce bytes read from storage. They solve different costs; both should be measured.

**Q5 — Spark plan:** Exchanges indicate data redistribution; sort operators indicate ordering work; hash aggregates indicate partial/final aggregation strategies; broadcast exchange shows a replicated small-side join; spill and long-tail tasks expose memory pressure or skew.

**Q6 — Snowflake profile:** Inspect partitions scanned, bytes scanned, operator row counts, join/aggregate operators, and spill. Use these measurements to decide whether pruning, warehouse sizing, clustering, or pre-aggregation is the appropriate intervention.

**Q7 — Broadcast:** Broadcast only when the dimension is reliably small relative to executor memory and the plan confirms a suitable join. Validate under realistic concurrency.

**Q8 — Physical layout:** Date partitioning/layout helps selective time-range access but can create small files or excessive partitions. Clustering is useful only when pruning gains justify maintenance. A maintained aggregate improves repeated reporting but adds freshness and correction complexity.

**Q9 — Late sales and corrections:** Track affected product/month keys and recompute or apply idempotent deltas. A status transition from completed to cancelled must reverse the prior contribution. Maintain source version/watermark information to reject stale updates.

**Q10 — Testing:** Use deterministic fixtures for exact threshold, ties, cancelled rows, multiple fact rows per product, duplicate dimension keys, missing products, NULLs, and month boundaries. Compare the same expected result in Spark SQL and Snowflake, then benchmark production-like scale separately.

### 10. Interviewer evaluation signals

- **Weak:** Writes a query that ranks raw fact rows, applies the threshold after ranking, ignores dimension duplicates, or gives generic tuning advice such as “add an index.”
- **Competent:** Produces the correct aggregation/window query, filters eligible products before ranking, and uses a deterministic tie-breaker.
- **Strong:** Explains grain, join fan-out, pruning, shuffle/window costs, decimal semantics, and the differences between Spark and Snowflake diagnostics.
- **Exceptional:** Identifies the SCD2 time-mapping limitation, designs correction-safe aggregate maintenance, validates plans with measured evidence, and weighs latency against compute/storage/maintenance cost.

The goal is not to memorize one optimizer trick. It is to show that the candidate can preserve semantics while diagnosing the actual bottleneck in each engine.
