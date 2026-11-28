# SQL and Databases

**Scope:** SQL reasoning, relational database behavior, analytical querying, data modeling, and query performance.

## Question collections

- [Analytical SQL and window functions](questions/01-analytical-sql-and-window-functions.md) — top-N with category thresholds, deterministic deduplication, NULL-safe anti-joins, late-arriving SCD Type 2 history, running totals, LAG/LEAD, ROLLUP/GROUPING, and daily/month-to-date sales with order contribution (Q-SQL-WIN-004).
- [Hive data warehouse engineering](questions/02-hive-data-warehouse.md) — large-table design, partitioning, bucketing, ORC/Parquet, statistics, MapReduce versus Tez, and execution diagnosis.
- [Dimensional modeling](questions/03-dimensional-modeling.md) — fact grain, dimensions, additive measures, surrogate keys, SCD, and many-to-many bridges.
- [Cross-engine query tuning](questions/04-cross-engine-query-tuning.md) — one shared Spark SQL/Snowflake query for monthly category ranking, eligibility thresholds, deterministic ties, and 500-million-row optimization.

## Detailed answer collections

- [Analytical SQL and window functions — detailed answers](answers/01-analytical-sql-and-window-functions-answers.md)
- [Hive data warehouse engineering — detailed answers](answers/02-hive-data-warehouse-answers.md)
- [Dimensional modeling — detailed answers](answers/03-dimensional-modeling-answers.md)
- [Cross-engine query tuning — detailed answers](answers/04-cross-engine-query-tuning-answers.md)

## Planned coverage

- Joins, aggregation, NULL semantics, subqueries, and CTEs.
- Window functions, ranking, top-N, deduplication, gaps and islands.
- SCD patterns, CDC, reconciliation, and incremental processing.
- Transactions, isolation levels, locking, and concurrency.
- Indexing, partitioning, execution plans, and query optimization.
- Large-volume analytical SQL and database-specific behavior.

SQL exercises should include schemas, representative rows, expected results, and a clear explanation of query logic and edge cases.

## Additional analytical SQL coverage

The analytical SQL collection also covers frequency ranking, genuine NULL versus subtotal NULL, and large-aggregation performance. Every primary question links to its detailed answer, and every answer links back using its stable question ID.
