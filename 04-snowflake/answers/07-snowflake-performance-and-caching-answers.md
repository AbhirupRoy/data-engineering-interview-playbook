# Snowflake Performance Folklore, Clustering, and Caching — Detailed Answers

<a id="q-sf-perf-001"></a>

## Q-SF-PERF-001 — Diagnose Clustering, Warehouse Sizing, and Cache Behavior Before Changing Anything

[Back to question](../questions/07-snowflake-performance-and-caching.md#q-sf-perf-001)

### 1. What this tests

Each of the three requests is a plausible fix proposed before diagnosis. The candidate is not being asked to disagree; they are being asked whether they reach for evidence (Query Profile, clustering metrics, credit arithmetic) before touching clustering or warehouse size. Listen for "it depends on X, I would check Y" rather than a feature list.

### 2. Request 1: "Add a clustering key on EVENT_DATE"

**Evidence to collect**

1. In Query Profile, compare *partitions scanned* with *partitions total* on the table scan operator. Also note bytes scanned and whether the scan is the dominant operator.
2. Measure how well the table is already clustered on the candidate columns. `SYSTEM$CLUSTERING_INFORMATION` and `SYSTEM$CLUSTERING_DEPTH` accept any columns, so they can evaluate a candidate key even when no clustering key is defined.

~~~sql
SELECT SYSTEM$CLUSTERING_INFORMATION('PROD.ANALYTICS.EVENTS', '(EVENT_DATE)');
SELECT SYSTEM$CLUSTERING_DEPTH('PROD.ANALYTICS.EVENTS', '(EVENT_DATE)');
~~~

Interpretation (illustrative): a low average depth (close to 1) and a high share of constant partitions mean value ranges barely overlap, so a date filter can already skip most partitions. A high average overlap and depth mean the same date values are scattered across many micro-partitions.

**What the evidence can say**

| Observation | Likely meaning | Decision |
|---|---|---|
| 400 of 40,000 partitions scanned for a one-day filter | Pruning already works | Clustering will not help; look at joins, spill, or result size |
| 38,000 of 40,000 scanned although the filter is selective | Poor pruning on that column | Investigate layout; clustering becomes a candidate |
| Low depth on `EVENT_DATE`, high depth on `CUSTOMER_ID` | The date key is naturally clustered | Do not cluster on date; consider whether customer lookups justify a key |
| Pruning fine, but one join output is 50x its inputs | Join fan-out from duplicate keys | Fix the join or the data, not the layout |

**Natural clustering.** Data loaded in date order tends to produce micro-partitions with narrow, mostly non-overlapping date ranges. That layout can erode when late-arriving data is backfilled across old dates, when many updates and merges rewrite micro-partitions, or when loads are re-sorted by something else. If none of those applies, the proposal solves a problem the table does not have.

**Cost side.** Automatic clustering runs as a serverless service and consumes credits continuously as data changes, in addition to the storage used by reorganized partitions. A key is usually not worth it when:
- the table is small (pruning cannot save much),
- the table churns heavily (maintenance may cost more than the saved scans),
- the key has very high cardinality such as a raw timestamp to the second (truncate, for example `TO_DATE(EVENT_TS)`),
- queries do not filter selectively on the key, or
- a different key matches the dominant workload.

Compare measured query savings (bytes scanned, runtime, credits) with the clustering credits reported for the table before and after a trial.

**Perturbation.** *"Same scenario, but the table is 5 GB."* A candidate who understands the mechanism re-reasons immediately: there are few micro-partitions, so scan savings are small and maintenance rarely pays off. A candidate reciting a rule does not adjust.

### 3. Request 2: "LARGE will take 5 minutes"

For standard warehouses, credits per hour double with each size (MEDIUM 4, LARGE 8). Verify the figures for your warehouse type. Doubling the size can at best halve elapsed time, and only if the query parallelizes well.

| Outcome on LARGE | Elapsed | Credits | Verdict |
|---|---:|---:|---|
| MEDIUM baseline | 10.0 min | 0.67 | — |
| Perfect 2.0x speedup | 5.0 min | 0.67 | Same cost, half the wait |
| 1.4x speedup | 7.1 min | 0.95 | About 42% more credits for a modest gain |
| 3.3x speedup | 3.0 min | 0.40 | Cheaper and faster; typical when spilling disappears |

A speedup above 2x is plausible only because the MEDIUM run was doing something wasteful, most often spilling to local or remote storage, so more memory removes work rather than just adding parallelism. A speedup below 2x is common when the query is dominated by a step that does not parallelize, a skewed join, a small input, or time that is not execution at all (queueing, compilation).

**Evidence before resizing**
- Query Profile: bytes spilled to local and remote storage, the most expensive operators, and the share of time on each.
- Query history: execution time versus queued time.
- Whether the scan is the problem (pruning) rather than compute.

**Scale up versus scale out.** Scaling up (a larger warehouse) can help one heavy, memory-bound or parallelizable query. A multi-cluster warehouse adds clusters to handle concurrency and reduce queueing; it does not make a single query faster and does not repair a bad plan.

### 4. Request 3: "It was instant yesterday"

Three separate mechanisms are in play, and a candidate should keep them apart.

| Layer | What it stores | Lifetime and conditions |
|---|---|---|
| Metadata | Table statistics such as row counts and min/max values | Maintained by Snowflake; lets some aggregates avoid scanning |
| Result cache (persisted query results) | The final result of a previous query | Expires after 24 hours; each reuse resets that, up to 31 days from first execution. Reuse typically requires exactly matching query text, unchanged underlying data and micro-partitions, a role with the needed privileges, and no changed settings that affect the result. It is not guaranteed even when conditions are met. Can be disabled per session with `USE_CACHED_RESULT` |
| Warehouse (local disk) cache | Table data read from storage, held on the warehouse's local SSD | Cleared when the warehouse suspends; helps different queries that read the same data |

The dashboard probably returned from the result cache or a warm warehouse cache yesterday. After suspend and resume, the warehouse cache is gone, and if the data changed, the query text changed (for example, a different date literal), or 24 hours passed, the result cache cannot answer either. The query is then reading from remote storage again.

**Auto-suspend trade-off.** Each time a warehouse resumes it is billed for a minimum of 60 seconds. A short auto-suspend saves idle credits but discards the warm cache; a longer one keeps caches and costs idle time.

| Workload | Reasonable direction |
|---|---|
| Sporadic nightly ETL that reads each table once | Short auto-suspend; cache value is low |
| Busy dashboard warehouse with repeated reads of the same tables | Longer auto-suspend, chosen by measuring repeat-read benefit against idle credits |

The right value comes from measuring, not from a rule.

### 5. Fair benchmarking

- Disable the result cache for the comparison (`ALTER SESSION SET USE_CACHED_RESULT = FALSE`), or the second run measures a lookup.
- Decide whether you are comparing cold or warm warehouse performance and keep that constant. Run each variant several times; report the first cold run and the warm runs separately.
- Use the same warehouse size, the same data, and a quiet period; note queueing.
- Compare bytes scanned, partitions scanned, spill, elapsed time, and credits, not elapsed time alone.

The "40x improvement" in the challenge prompt is usually a cached second execution.

<a id="q-sf-perf-001-follow-ups"></a>

### Q-SF-PERF-001 — Follow-up answers

1. **Pruning evidence and clustering functions:** Query Profile's table scan operator shows partitions scanned versus total partitions and bytes scanned. SYSTEM$CLUSTERING_INFORMATION and SYSTEM$CLUSTERING_DEPTH can evaluate clustering information for a specified expression/column set even before it is defined as a clustering key. They describe overlap/depth, not guaranteed query speedup; correlate them with actual predicates and workload.
2. **Natural clustering:** Chronological ingestion can place nearby event dates in the same micro-partitions, yielding good date pruning without an explicit key. Backfills, updates/deletes, mixed ingestion order, and transformations that rewrite data can scatter dates and increase overlap.
3. **Automatic clustering cost:** Automatic clustering consumes serverless credits as it reclusters changed data and may add storage/maintenance churn. It is often unjustified for small tables, infrequently queried tables, low-selectivity predicates, high-churn tables, or tables already naturally clustered well. Compare ongoing credits with measured query savings.
4. **If table is 5 GB:** There are relatively few micro-partitions and the absolute scan cost is usually small. Clustering maintenance is unlikely to repay itself unless there is a very high-frequency selective workload with clear measured latency/cost impact. Start with no clustering and prove otherwise.
5. **Warehouse size arithmetic:** Warehouse credit rates scale with size, while elapsed-time speedup is workload-dependent. If MEDIUM takes 10 minutes, a perfect 2x speedup gives LARGE 5 minutes; 1.4x gives about 7.14 minutes; 3.3x gives about 3.03 minutes. A 2x speedup may be plausible for parallelizable compute-bound work; 1.4x can occur with serial, scan, or contention limits; 3.3x can occur when the larger warehouse avoids spill or unlocks much more parallelism, but must be measured. Compare credits = size multiplier × active runtime, including the minimum billing interval.
6. **Spill and sizing:** Query Profile reports bytes spilled to local and remote storage on relevant operators. Remote spill is especially costly. A larger warehouse may provide more memory/compute and reduce spill, making scale-up plausible; first check join cardinality, skew, and unnecessary sort/shuffle because sizing does not fix bad SQL.
7. **Scale up versus out:** Scale up for a single query limited by compute/memory or spilling. Scale out with multi-cluster for concurrent-query queueing. Multi-cluster does not make one query execute faster by itself and does not fix poor pruning or join explosion.
8. **Result cache:** Persisted query results can be reused when Snowflake's eligibility conditions are met, commonly requiring matching query text and unchanged underlying data/role/semantics. Results generally remain reusable for up to 24 hours after last use, with a maximum of 31 days from initial execution under the documented extension behavior; reuse is not guaranteed. Data changes, query changes, privileges, or session settings can prevent reuse. This differs from warehouse local disk cache, which stores table data read from storage.
9. **Suspend and auto-suspend:** Suspending a warehouse clears its local data cache; persisted result cache is a separate service and may remain eligible. Sporadic ETL that rarely rereads the same data usually favors short auto-suspend. A busy dashboard with frequent repeat scans may benefit from a longer suspend interval if saved compute exceeds idle credits. Warehouse resume has a minimum billing interval; measure the trade-off.
10. **Fair cache benchmarking:** Disable persisted result reuse with USE_CACHED_RESULT=FALSE for execution comparisons. Decide whether cold or warm warehouse-cache performance is being measured, keep that condition consistent, use the same warehouse/data/query, run multiple trials, report first and subsequent runs separately, and compare scan bytes, partitions, spill, elapsed time, and credits.


### 7. Evaluation signals

- **Weak:** "Clustering improves performance." "Bigger warehouse is faster." "Snowflake is randomly slow."
- **Competent:** Knows Query Profile, partitions scanned versus total, spill, and that result and warehouse caches exist.
- **Strong:** Uses clustering metrics before defining a key, does the credit arithmetic, separates cache layers, and designs a benchmark that disables result reuse.
- **Exceptional:** Re-reasons instantly when a variable changes (table size, workload), ties auto-suspend to measured repeat-read benefit, and quantifies clustering cost against savings.

**Red flags:** treating clustering as a default; assuming resizing is linear; not knowing the warehouse cache is lost on suspend; benchmarking with an unmeasured warm cache.

### 8. Interviewer calibration

Accept different tuning orders if each step is evidence-driven. Do not require memorized sizing figures; require the *shape* of the cost arithmetic. Verify version-sensitive behavior (new clustering implementations, warehouse generations) against current Snowflake documentation.

### 9. References

- [Using persisted query results](https://docs.snowflake.com/en/user-guide/querying-persisted-results)
- [SYSTEM$CLUSTERING_INFORMATION](https://docs.snowflake.com/en/sql-reference/functions/system_clustering_information)
- [SYSTEM$CLUSTERING_DEPTH](https://docs.snowflake.com/en/sql-reference/functions/system_clustering_depth)

The SQL above is illustrative and was not executed against a Snowflake account; the credit table was computed arithmetically.

---

## Challenge prompt answers

These responses map to the three challenge prompts in the [performance and caching question](../questions/07-snowflake-performance-and-caching.md).

<a id="q-sf-perf-001-challenges"></a>

1. **95% scanned for CUSTOMER_ID, 1% for EVENT_DATE:** This demonstrates weaker pruning for customer lookups, not automatic justification for clustering. Measure table size, customer predicate selectivity, query frequency, clustering depth/overlap, load/update churn, automatic-clustering credits, and expected scan savings. Compare against no change and other access strategies.
2. **40x back-to-back improvement:** The second execution may have used persisted result cache or a warm warehouse local data cache. Compare cold and warm runs separately, disable result reuse when measuring execution, and keep warehouse/data/query identical.
3. **Raw timestamp clustering:** High-cardinality timestamps often distribute values across many micro-partitions and may not provide useful grouping. Consider a coarser expression such as event date/hour only when query predicates and clustering-expression support align; measure pruning and maintenance cost.

