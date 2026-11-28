# Analytical SQL and Window Functions — Interview Questions

<a id="q-sql-win-001"></a>

## Q-SQL-WIN-001 — Top Products by Revenue with a Category Threshold

**Difficulty:** Advanced  
**Category:** Window functions and analytical SQL  
**Question type:** SQL coding + reasoning

**Primary question**

Given `products(product_id, product_name, category_id)` and `sales(sale_id, product_id, quantity, unit_price)`, write a query to return the top three products by revenue within each category, but exclude any product whose revenue is less than 10% of its category's total revenue.

Explain the query, provide sample data and expected output, and handle ties deliberately.

**Follow-ups**

1. Should revenue be calculated before or after joining the product dimension?
2. Why can a join accidentally multiply revenue?
3. Should you use `ROW_NUMBER`, `RANK`, or `DENSE_RANK`?
4. How would you include products with zero sales?
5. What changes if the 10% threshold is inclusive?
6. How would you validate the result against source totals?

**Answer:** [Read the detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-win-001)

<a id="q-sql-win-002"></a>

## Q-SQL-WIN-002 — Deduplicate Records Using Business Rules

**Difficulty:** Advanced  
**Category:** Window functions and data quality  
**Question type:** SQL coding

**Primary question**

A customer change table contains multiple records per `customer_id`, including an ingestion timestamp, source update timestamp, and source priority. Write SQL to retain the correct record per customer. Explain how you resolve ties and why arbitrary ordering is dangerous.

**Follow-ups**

1. What if two records have identical timestamps?
2. What if a later-arriving record contains an older source update?
3. How would you preserve deleted/tombstone records?
4. How would you make the process repeatable across incremental batches?

**Answer:** [Read the detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-win-002)

<a id="q-sql-trans-001"></a>

## Q-SQL-TRANS-001 — NULL Semantics and Anti-Joins

**Difficulty:** Advanced  
**Category:** SQL semantics  
**Question type:** Query reasoning

**Primary question**

Explain why `NOT IN` can behave unexpectedly when the subquery returns NULL. Rewrite the query safely and compare `NOT EXISTS`, `LEFT JOIN ... IS NULL`, and `NOT IN`.

**Follow-ups**

1. What does SQL three-valued logic mean?
2. Which columns must be non-null for a `NOT IN` rewrite to be safe?
3. How do duplicate rows affect each formulation?
4. What should you inspect in the execution plan before claiming one form is faster?

**Answer:** [Read the detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-trans-001)


<a id="q-sql-scd-001"></a>

## Q-SQL-SCD-001 — Build SCD Type 2 History from Out-of-Order Events

**Difficulty:** Senior  
**Category:** Dimensional modeling, event ordering, and window functions  
**Question type:** SQL design + correctness analysis

**Primary question**

An incoming customer event table contains `customer_id`, `status`, `event_ts`, `ingested_at`, and `event_id`. Events can arrive late and out of order. Build a Type 2 history table with `valid_from`, `valid_to`, and `is_current`.

Explain how you would deduplicate events, resolve events with the same timestamp, remove consecutive events that do not change the state, and construct non-overlapping validity intervals. State how late-arriving events affect already published history.

**Progressive follow-ups**

1. Why is applying LEAD directly to raw events often incorrect?
2. How do you define a deterministic ordering when two events share an event timestamp?
3. Should repeated identical statuses create new dimension versions?
4. What does an open-ended `valid_to` represent?
5. How would you repair history when an older event arrives after later intervals have already been published?
6. How would you make a batch rerun idempotent?
7. What changes if events include deletes or explicit reactivation?
8. How would you test gaps, overlaps, same-time conflicts, and late arrivals?

**Answer:** [Read the detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-scd-001)

<a id="q-sql-win-003"></a>
## Q-SQL-WIN-003 — Running Totals, LAG/LEAD, and Frequency Ranking

**Difficulty:** Intermediate–Advanced | **Type:** SQL coding and reasoning

Given `orders(order_id, customer_id, order_date, amount)`, calculate a customer-level running total, compare each order with the previous and next order, and find the three most frequent non-NULL values in a separate source column. Explain ties, NULLs, duplicate dates, and deterministic ordering.

**Follow-ups**
1. Why include a unique tie-breaker in the window ORDER BY?
2. How do ROWS and RANGE frames differ when order values are duplicated?
3. What do LAG/LEAD return at partition boundaries?
4. How would you return all values tied at the third frequency rank?
5. How would you reset a running total monthly?

**Answer:** [Detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-win-003)

<a id="q-sql-agg-001"></a>
## Q-SQL-AGG-001 — ROLLUP, GROUPING, and Large-Scale Subtotal Performance

**Difficulty:** Advanced | **Type:** SQL coding and performance analysis

Given `sales(department, product, revenue)`, return detail rows, department subtotals, and a grand total using `ROLLUP`. Use `GROUPING` to distinguish generated subtotal NULLs from genuine source NULLs. Show expected output and discuss performance on a multi-billion-row fact table.

**Follow-ups**
1. What grouping sets does ROLLUP(department, product) produce?
2. How does column order change the hierarchy?
3. How do GROUPING and GROUPING_ID differ?
4. When are CUBE and GROUPING SETS preferable?
5. Does HAVING remove the cost of computing grouping levels?
6. How do cardinality, spill, partition pruning, pre-aggregation, and query plans affect performance?

**Answer:** [Detailed answer](../answers/01-analytical-sql-and-window-functions-answers.md#q-sql-agg-001)
