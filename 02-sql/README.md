# SQL and Databases

**Scope:** SQL reasoning, relational database behavior, analytical querying, data modeling, and query performance.

## Question collections

- [Analytical SQL and window functions](questions/01-analytical-sql-and-window-functions.md) — top-N with category thresholds, deterministic deduplication, NULL-safe anti-joins, and late-arriving SCD Type 2 history.
- [Hive data warehouse engineering](questions/02-hive-data-warehouse.md) — large-table design, partitioning, bucketing, ORC/Parquet, statistics, MapReduce versus Tez, and execution diagnosis.
- [Dimensional modeling](questions/03-dimensional-modeling.md) — fact grain, dimensions, additive measures, surrogate keys, SCD, and many-to-many bridges.

## Detailed answer collections

- [Analytical SQL and window functions — detailed answers](answers/01-analytical-sql-and-window-functions-answers.md)
- [Hive data warehouse engineering — detailed answers](answers/02-hive-data-warehouse-answers.md)
- [Dimensional modeling — detailed answers](answers/03-dimensional-modeling-answers.md)

## Planned coverage

- Joins, aggregation, NULL semantics, subqueries, and CTEs.
- Window functions, ranking, top-N, deduplication, gaps and islands.
- SCD patterns, CDC, reconciliation, and incremental processing.
- Transactions, isolation levels, locking, and concurrency.
- Indexing, partitioning, execution plans, and query optimization.
- Large-volume analytical SQL and database-specific behavior.

SQL exercises should include schemas, representative rows, expected results, and a clear explanation of query logic and edge cases.

## Additional analytical SQL coverage

The [analytical SQL collection](questions/01-analytical-sql-and-window-functions.md) also covers running totals, LAG/LEAD, frequency ranking, ROLLUP, GROUPING, genuine NULL versus subtotal NULL, and large-aggregation performance.

- [Q-SQL-WIN-004 — Daily sales, month-to-date running totals, and order contribution](questions/01-analytical-sql-and-window-functions.md#q-sql-win-004) — daily versus order grain, monthly denominators, and 500-million-row optimization.
