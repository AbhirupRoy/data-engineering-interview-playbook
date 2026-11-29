# Dimensional Modeling — Interview Questions

<a id="q-sql-model-001"></a>

## Q-SQL-MODEL-001 — Design Fact and Dimension Tables for an Analytical Business Process

**Difficulty:** Senior  
**Category:** Data warehousing and dimensional modeling  
**Question type:** Modeling exercise + trade-offs

**Primary question**

A retail business wants to analyze orders, order lines, payments, product performance, customer behavior, and daily sales. Design a dimensional model that supports these questions while preserving historical customer and product attributes.

Explain the grain of each fact table, dimension keys, measures, slowly changing dimensions, late-arriving dimensions, and how you would prevent double counting when joining facts.

**Progressive follow-ups**

1. What is the grain of the order-line fact? Why must grain be declared before choosing columns?
2. Would orders, order lines, and payments belong in one fact table? Explain the risk of mixing different grains.
3. Which measures are additive, semi-additive, or non-additive?
4. When would you use a surrogate key rather than the source business key?
5. How would you implement Type 1 and Type 2 dimension changes?
6. How would you handle a fact arriving before its dimension record?
7. How do you model a many-to-many relationship such as an order containing products with multiple promotions?
8. How would you validate referential integrity and reconcile facts to source totals?

**Answer:** [Read the detailed answer](../answers/03-dimensional-modeling-answers.md#q-sql-model-001)
