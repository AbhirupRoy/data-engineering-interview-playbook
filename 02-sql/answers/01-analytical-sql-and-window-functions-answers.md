# Analytical SQL and Window Functions — Detailed Answers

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
