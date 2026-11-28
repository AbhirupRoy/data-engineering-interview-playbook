# Cross-Engine SQL Query Tuning — Interview Question

<a id="q-sql-tune-001"></a>

## Q-SQL-TUNE-001 — Rank Products by Monthly Category Revenue and Optimize the Query

**Difficulty:** Intermediate–Advanced  
**Category:** Analytical SQL, query tuning, and warehouse execution  
**Question type:** SQL coding + execution-plan reasoning  
**Target engines:** PySpark SQL and Snowflake (using one shared query)

### Scenario

You receive a large transactional sales fact table and a relatively small product dimension. The business wants a monthly report showing the top three products in each category.

For each calendar month and product category:

1. Calculate completed sales revenue per product.
2. Calculate total category revenue for that month.
3. Exclude products contributing **less than 10%** of that category's monthly revenue.
4. From the remaining products, return the **three highest-revenue products**.
5. Return the product's revenue contribution percentage and a deterministic rank.

If products tie on revenue, use the lower `product_id` as the tie-breaker. Return at most three products per month/category.

### Schema

Assume `dim_product.product_id` is unique and each product belongs to exactly one category for the reporting period.

```sql
CREATE TABLE fact_sales (
    sale_id BIGINT,
    sale_date DATE,
    product_id INT,
    quantity INT,
    unit_price DECIMAL(12,2),
    sale_status VARCHAR(20)
);

CREATE TABLE dim_product (
    product_id INT,
    product_name VARCHAR(100),
    category_id INT,
    category_name VARCHAR(100)
);
```

Assume the fact table contains approximately 500 million rows, is append-heavy, and is commonly filtered by date. The product dimension is small enough to fit comfortably in memory in a typical Spark job.

### Sample data

```sql
INSERT INTO dim_product VALUES
(101, 'Laptop',      10, 'Electronics'),
(102, 'Phone',       10, 'Electronics'),
(103, 'Headphones',  10, 'Electronics'),
(104, 'Camera',      10, 'Electronics'),
(201, 'Chair',       20, 'Furniture'),
(202, 'Desk',        20, 'Furniture'),
(203, 'Lamp',        20, 'Furniture'),
(204, 'Sofa',        20, 'Furniture');

INSERT INTO fact_sales VALUES
(1,  '2025-01-02', 101, 1, 1000.00, 'COMPLETED'),
(2,  '2025-01-03', 101, 1,  500.00, 'COMPLETED'),
(3,  '2025-01-04', 102, 2,  300.00, 'COMPLETED'),
(4,  '2025-01-05', 103, 1,  300.00, 'COMPLETED'),
(5,  '2025-01-06', 104, 1,   20.00, 'COMPLETED'),
(6,  '2025-01-07', 104, 1,   50.00, 'COMPLETED'),
(7,  '2025-01-08', 201, 1,  200.00, 'COMPLETED'),
(8,  '2025-01-09', 201, 1,  100.00, 'COMPLETED'),
(9,  '2025-01-10', 202, 1,  500.00, 'COMPLETED'),
(10, '2025-01-11', 203, 1,  100.00, 'COMPLETED'),
(11, '2025-01-12', 204, 1,  100.00, 'COMPLETED'),
(12, '2025-01-13', 101, 1,  900.00, 'CANCELLED');
```

### Expected output

For January 2025, cancelled sales are excluded. Electronics revenue is 2,470.00; Furniture revenue is 1,000.00. The camera contributes only 2.83% and is excluded. Lamp and Sofa tie, so the product ID tie-breaker determines their order.

| month_start | category_name | product_name | product_revenue | category_revenue | contribution_pct | product_rank |
|---|---|---|---:|---:|---:|---:|
| 2025-01-01 | Electronics | Laptop | 1500.00 | 2470.00 | 60.73 | 1 |
| 2025-01-01 | Electronics | Phone | 600.00 | 2470.00 | 24.29 | 2 |
| 2025-01-01 | Electronics | Headphones | 300.00 | 2470.00 | 12.15 | 3 |
| 2025-01-01 | Furniture | Desk | 500.00 | 1000.00 | 50.00 | 1 |
| 2025-01-01 | Furniture | Chair | 300.00 | 1000.00 | 30.00 | 2 |
| 2025-01-01 | Furniture | Lamp | 100.00 | 1000.00 | 10.00 | 3 |

### Primary question

Write **one SQL query** that runs in both **Spark SQL** (called through `spark.sql(...)`) and **Snowflake SQL** without maintaining two different business-logic implementations. Use the same query to produce the expected output.

Explain:
- Why the fact table should be filtered and aggregated before joining the product dimension.
- Why the 10% threshold must be applied before ranking if the requirement is the top three *eligible* products.
- Why `ROW_NUMBER` is appropriate here and how the tie-breaker makes the result deterministic.
- How you would tune and validate this query against 500 million fact rows in both engines.

### Progressive follow-ups

1. What incorrect result can occur if the product dimension contains duplicate `product_id` rows? How would you detect and prevent join fan-out?
2. What changes if the dimension is a Type 2 slowly changing dimension rather than one current row per product?
3. Why is `product_revenue >= category_revenue * 0.10` preferable to filtering on a rounded percentage?
4. What is the difference between reducing rows before a window operation and reducing bytes scanned from storage?
5. In Spark, what do the physical plan's exchanges, sort, hash aggregate, broadcast exchange, and spill metrics tell you?
6. In Snowflake, what would you inspect in Query Profile to assess micro-partition pruning, bytes scanned, join/aggregation cost, and spilling?
7. When would you broadcast `dim_product` in Spark? Why should you not add a broadcast hint blindly?
8. Would you partition the fact table by `sale_date`, cluster it, or create a maintained product/month aggregate? Explain the workload assumptions and maintenance costs.
9. How would late-arriving sales, corrections, and status changes affect a maintained aggregate and its idempotent refresh?
10. How would you test correctness and performance without assuming that a faster plan is necessarily a correct plan?

**Answer:** [Read the detailed answer](../answers/04-cross-engine-query-tuning-answers.md#q-sql-tune-001)
