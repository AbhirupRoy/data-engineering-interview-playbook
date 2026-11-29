# Snowflake Performance Folklore, Clustering, and Caching — Interview Questions

<a id="q-sf-perf-001"></a>

## Q-SF-PERF-001 — Diagnose Clustering, Warehouse Sizing, and Cache Behavior Before Changing Anything

**Difficulty:** Senior  
**Category:** Query performance, physical design, compute sizing, and caching  
**Question type:** Scenario with plausible-but-incomplete proposals  
**Competencies:** Evidence-based tuning, micro-partition pruning, cost arithmetic, cache layers, benchmarking discipline

**Scenario**

A 2 TB `EVENTS` table is loaded once a day, in event-date order, and queried mostly by `EVENT_DATE` and sometimes by `CUSTOMER_ID`. Three requests reach you in the same week:

1. "Date-filtered queries are slow. Add a clustering key on `EVENT_DATE`."
2. "This report takes 10 minutes on a MEDIUM warehouse. Move it to LARGE and it will take 5."
3. "The dashboard was instant yesterday. This morning, after the warehouse auto-suspended and resumed, it is slow. Snowflake is randomly slow."

**Primary question**

For each request, state what evidence you would collect before changing anything, what several different root causes could look like in that evidence, and what you would decide. Explain which caches exist, what each one can and cannot do, and how auto-suspend interacts with them.

**Progressive follow-ups**

1. What in Query Profile tells you whether pruning is the problem? What do `SYSTEM$CLUSTERING_INFORMATION` and `SYSTEM$CLUSTERING_DEPTH` measure, and can they evaluate a candidate key before you define it?
2. The table is loaded chronologically. Why might `EVENT_DATE` already be well clustered without any clustering key? What later behavior can destroy that natural clustering?
3. What recurring cost does automatic clustering add? Name situations where a clustering key is not worth it.
4. Same scenario, but the table is 5 GB. What changes in your answer?
5. A query takes 10 minutes on MEDIUM. Work out cost and elapsed time on LARGE for three outcomes: a perfect 2x speedup, a 1.4x speedup, and a 3.3x speedup. Which of those outcomes is plausible, and what would explain each?
6. What does spilling to local or remote storage look like in Query Profile, and how does it change the sizing decision?
7. When do you scale up, and when do you scale out with a multi-cluster warehouse? What does each fail to fix?
8. Describe the result cache: what must be true for a result to be reused, how long does it live, and what invalidates it? How is it different from the warehouse cache?
9. What happens to the warehouse cache on suspend? How would you choose an auto-suspend value for a sporadic ETL warehouse versus a busy dashboard warehouse?
10. How do you benchmark two variants of a query fairly when caches are involved?

**Challenge prompts**

- Query Profile shows 95% of partitions scanned for a filter on `CUSTOMER_ID`, but only 1% for `EVENT_DATE`. Does that justify clustering on `CUSTOMER_ID`? What else do you need to know?
- A teammate demonstrates "the fix" by running the old and new query back to back and shows a 40x improvement. What did they likely measure?
- Someone proposes clustering on the raw event timestamp. What is wrong with that key, and how would you reshape it?

**Related existing questions:** [Q-SF-ARCH-001](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-arch-001), [Q-SF-OPS-001](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-ops-001), [Q-SF-FWK-001](../questions/02-snowflake-framework-engineering.md#q-sf-fwk-001). This question adds cache behavior, natural clustering, and sizing arithmetic rather than restating them.

**Answer:** [Read the detailed answer](../answers/07-snowflake-performance-and-caching-answers.md#q-sf-perf-001)
