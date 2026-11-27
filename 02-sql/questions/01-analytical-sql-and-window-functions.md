# Analytical SQL and Window Functions — Interview Questions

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
