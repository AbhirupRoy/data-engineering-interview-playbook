# Snowpark Python — Detailed Answers

<a id="q-sf-sp-001"></a>

## Q-SF-SP-001 — Build and Optimize a Snowpark Python Transformation Pipeline

[Back to question](../questions/06-snowflake-snowpark-python.md#q-sf-sp-001)

### 1. What problem is being tested?

This question tests whether a candidate understands Snowpark as a way to express data processing in Python while keeping relational work in Snowflake. It is not a syntax quiz.

A strong candidate should be able to:
- Explain the client/server execution boundary and lazy DataFrame evaluation.
- Express filtering, deterministic deduplication, aggregation, and writes as set-based operations.
- Avoid transferring large datasets into local Python memory.
- Choose between native SQL expressions, UDFs, UDTFs, and stored procedures based on the shape of the problem.
- Diagnose actual execution using generated SQL, query history, and Query Profile rather than judging performance from Python code appearance.
- Design tests and replay behavior that cover both transformation correctness and distributed execution failure.

### 2. Expected strong answer: where the work runs

Snowpark Python is a Python API for building and executing operations against Snowflake. A Snowpark DataFrame represents a relational plan; it is not a local in-memory collection of rows.

For the normal Snowpark client pattern:

1. The Python application creates a `Session` and constructs DataFrames.
2. Calls such as `filter`, `select`, `join`, `group_by`, and `with_column` build or extend a logical plan.
3. Snowpark translates supported operations into SQL.
4. An action submits the statement to Snowflake.
5. Snowflake's execution engine performs the relational work using warehouse compute.
6. Results are returned to the client only when the selected action requires them.

This is similar in broad shape to PySpark's lazy DataFrame API, but the execution engine is Snowflake, not a Spark driver/executor cluster. Snowpark client-side Python is not automatically distributed across warehouse nodes. Python UDFs and stored procedure handlers are separate server-side execution mechanisms.

A pandas DataFrame is normally an in-memory Python object. Converting a large Snowpark DataFrame to pandas transfers the result to the client and changes the resource boundary.

### 3. A set-based implementation

The following is an illustrative transformation function for a Snowpark client application. It assumes `SOURCE_SEQUENCE` is the authoritative ordering field and `EVENT_ID` is a stable unique tie-breaker. If the producer cannot guarantee a deterministic order, that is a source-contract defect to resolve rather than something the transformation can guess.

```python
from snowflake.snowpark import DataFrame, Session
from snowflake.snowpark.functions import col, row_number, sum as sf_sum, count as sf_count
from snowflake.snowpark.window import Window


def build_customer_order_summary(session: Session) -> DataFrame:
    """
    Build a customer-level summary from the latest event for each order.

    This function constructs a lazy Snowpark plan. It does not collect the
    source rows into the Python process or execute the query by itself.
    """
    events = session.table("RAW.PUBLIC.ORDER_EVENTS")

    latest_order_window = (
        Window.partition_by(col("ORDER_ID"))
        .order_by(
            col("SOURCE_SEQUENCE").desc(),
            col("EVENT_TS").desc(),
            col("EVENT_ID").desc(),
        )
    )

    latest_events = (
        events
        .filter(col("ORDER_ID").is_not_null())
        .with_column("_ROW_NUM", row_number().over(latest_order_window))
        .filter(col("_ROW_NUM") == 1)
        .filter(col("EVENT_TYPE").is_not_null() & (col("EVENT_TYPE") != "CANCELLED"))
    )

    summary = (
        latest_events
        .group_by(col("CUSTOMER_ID"))
        .agg(
            sf_count(col("ORDER_ID")).alias("ORDER_COUNT"),
            sf_sum(col("AMOUNT")).alias("TOTAL_REVENUE"),
        )
    )

    return summary


def publish_customer_order_summary(session: Session) -> None:
    """
    Execute the transformation and publish its result to a Snowflake table.

    save_as_table is an action: Snowflake executes the plan and writes the
    result. Choose overwrite/append/merge semantics according to the
    pipeline's agreed idempotency contract.
    """
    summary = build_customer_order_summary(session)

    summary.write.save_as_table(
        "ANALYTICS.PUBLIC.CUSTOMER_ORDER_SUMMARY",
        mode="overwrite",
        table_type="transient",
    )
```

This code illustrates the relational logic, not a complete production incremental-load design. In particular:
- `mode="overwrite"` is a full-rebuild example, not a safe default for every recurring pipeline.
- If the target must preserve history or support concurrent writers, use a staged batch and a deterministic `MERGE` or another explicit publication protocol.
- The example assumes cancelled latest events should remove an order from the aggregate. A business requirement to retain cancelled orders with zero revenue would produce different logic.
- The example excludes rows whose latest `EVENT_TYPE` is NULL; a production pipeline should validate allowed event types and route NULL/unknown types to an explicit reject or quarantine path rather than silently discarding them.
- Null amount behavior, currency, customer identity changes, late events, and source duplicates must be defined by the data contract.
- A source sequence that is only unique per partition needs the partition key in the ordering and deduplication contract.

For a recurring pipeline, carry a stable `RUN_ID` or source watermark, persist the input boundary, and record a durable completion state. The write strategy must be designed around what happens if the client loses its connection after the Snowflake statement commits.

### 4. Lazy evaluation and action boundaries

Common transformations generally extend the DataFrame plan rather than immediately returning all rows:

- `filter` / `where`: row predicate.
- `select`: projection.
- `with_column`: expression-based column derivation.
- `join`: relational join.
- `group_by` / `agg`: grouping and aggregation.
- `order_by`: relational ordering.

Common actions cause evaluation:
- `collect()`: executes and returns all result rows as Python `Row` objects.
- `count()`: executes a count operation and returns a scalar.
- `show()`: executes and displays a bounded sample (10 rows by default).
- `save_as_table()`: executes the plan to write data to a table.

Do not assume every method name that sounds like a read is an action; consult the API behavior for the Snowpark version in use. Also avoid accidentally evaluating the same expensive plan several times—for example, calling `count()`, `show()`, and then writing it can submit multiple statements.

Use `limit()` before a diagnostic collection:

```python
sample_rows = (
    build_customer_order_summary(session)
    .order_by(col("CUSTOMER_ID"))
    .limit(20)
    .collect()
)
```

The `limit` bounds returned rows; the ordering makes the sample reproducible when the ordering key is unique. It does not make an otherwise expensive upstream plan free.

### 5. Inspect the generated SQL and actual execution

Use multiple layers of evidence:

1. **Logical plan / generated SQL:** inspect the DataFrame's explain output or query-generation facilities available in the installed Snowpark version. This helps establish whether the intended filters, projections, joins, and aggregations are represented in SQL.
2. **Executed statement:** capture the query ID where available and correlate it with the application run ID.
3. **Query History:** inspect duration, status, warehouse, bytes scanned, rows produced, queue time, and other available execution metadata.
4. **Query Profile:** inspect the actual operator graph. Look for large scans, poor pruning, join output expansion, expensive aggregation, local/remote spilling, and time spent queued versus executing.
5. **Before/after comparison:** compare equivalent input volume, warehouse configuration, concurrency, and cache conditions. A single faster run is not proof of a durable improvement.

An explain plan is not the same thing as an actual runtime profile. The optimizer's plan is useful before execution; Query Profile shows what happened for a particular execution.

### 6. Prefer native relational expressions when they fit

Use built-in Snowpark functions and SQL expressions for common relational logic. They can be optimized by Snowflake's SQL engine and avoid a Python execution boundary.

A Python UDF is justified when the required logic cannot reasonably be expressed using built-in SQL/Snowpark operations or when a suitable existing function/package provides meaningful value. Consider:
- Serialization and conversion between SQL values and Python handler values.
- Python runtime and package availability.
- Per-row invocation overhead for scalar UDFs.
- Handler memory and execution constraints.
- Whether the function prevents useful optimizer transformations or increases data processed.
- The maintenance and deployment cost of another server-side artifact.

A vectorized Python UDF receives batches (for example, pandas Series/DataFrames) rather than invoking the handler once per row. This can help when the algorithm and libraries operate efficiently on batches, especially numerical or machine-learning workloads. It does not guarantee a speedup. Batch membership and size are controlled by the runtime; do not assume a fixed batch size or depend on rows appearing together.

A Python UDTF is useful when custom logic must emit zero, one, or multiple rows for each input row or partition. A stored procedure is suited to procedural orchestration, multi-statement workflows, and controlled operations; it is not automatically the best choice for a simple relational transformation.

| Requirement | Usually consider first |
|---|---|
| Filter, join, aggregate, window, deduplicate | Snowpark DataFrame expressions / SQL |
| Custom scalar calculation not practical in SQL | Python UDF |
| Expand an input into multiple output rows | Python UDTF |
| Coordinate multiple statements or procedural workflow | Stored procedure |
| Return a small result to application logic | Bounded `collect()` / scalar action |

### 7. Avoid accidental client-side processing

The following pattern is dangerous for large tables:

```python
rows = session.table("RAW.PUBLIC.ORDER_EVENTS").collect()
# Python loops over every row to deduplicate and aggregate.
```

It:
- Transfers all selected rows over the network.
- Consumes client memory.
- Moves work away from Snowflake's set-based optimizer.
- Creates a single-process bottleneck unless the application builds its own parallel processing system.
- Makes retry and partial-result behavior harder to reason about.

Likewise, `to_pandas()` is appropriate for bounded analysis or model workflows where the result is intentionally small enough for client memory. It is not a substitute for a distributed table transformation.

Keep large transformations in Snowflake and write the result back there. Pull only bounded diagnostics, control totals, or small metadata needed by the orchestrator.

### 8. Dependency and deployment considerations

A local Snowpark client application and a server-side Python handler are different deployment targets.

**Client application**
- Runs in the application's Python environment.
- Uses a Snowpark session/connection to submit statements.
- Uses the project's dependency lock and deployment process.
- Must manage credentials securely, session lifecycle, connection failures, and query IDs.
- Should pin and test compatible Snowpark client versions.

**Python UDF or stored procedure**
- Runs in Snowflake's managed Python execution environment.
- Has a supported Python runtime and package availability model.
- May require package declarations, an approved package source, imports/stages, or deployment tooling.
- Has server-side handler constraints and different observability/debugging boundaries.
- Must be integration-tested in the Snowflake environment; a locally importable dependency is not proof that the deployed handler can import it.

Do not assume arbitrary local packages, operating-system libraries, filesystem paths, network access, or runtime versions are available to a server-side handler. Check the current runtime and package documentation at deployment time.

### 9. Testing strategy

Separate pure business logic from Snowpark-specific plan construction where practical.

**Unit tests without Snowflake**
- Test deterministic event ordering and tie-breaker policy as pure Python logic.
- Test business rules for cancellations, nulls, invalid event types, and monetary values.
- Test metadata validation and run-state transitions.
- Test retry classification and the response to ambiguous client failures.

**Snowflake integration tests**
- Create isolated temporary or transient input and target objects.
- Insert a controlled fixture with duplicate events, equal timestamps, out-of-order sequence values, cancellations, nulls, and multiple customers.
- Execute the Snowpark plan and compare exact output rows and aggregates.
- Verify generated SQL/plan behavior for critical transformations.
- Test write modes, `MERGE` semantics, transaction behavior, and retry after a simulated lost client response.
- Capture query IDs and clean up test objects.

A local mock can test application orchestration, but it cannot prove Snowflake SQL compilation, data-type coercion, UDF package availability, warehouse execution, or actual transaction semantics.

### 10. Performance diagnosis

Do not start by increasing warehouse size. First establish where time and resources are spent.

| Symptom | Evidence to inspect | Possible response |
|---|---|---|
| High bytes scanned | Query Profile scan operators, pruning, filters, selected columns | Push selective predicates early; avoid unnecessary columns; review micro-partition locality and data layout |
| Join output much larger than inputs | Join operator row counts, key uniqueness, join predicates | Validate key cardinality, deduplicate dimensions, correct join condition |
| Large aggregation cost | Input rows, group cardinality, spill, plan | Reduce unnecessary input; aggregate at the correct grain; inspect skew/cardinality |
| Local/remote spill | Query Profile spill metrics and operator memory pressure | Reduce intermediate volume, simplify joins/aggregations, then evaluate warehouse resources |
| High queue time | Query history queue metrics, concurrency, warehouse load | Address workload contention/isolation; scaling up a single query is not necessarily the fix |
| Python UDF dominates | UDF operator/runtime, rows/bytes passed, package work | Replace with native expressions where possible; filter/project before UDF; consider vectorization when appropriate |
| Repeated full scans | Query history and plan across pipeline steps | Combine compatible transformations or persist a deliberate intermediate result when justified |

Performance claims must be measured on representative data and comparable warehouse conditions. A larger warehouse may reduce elapsed time while increasing credit consumption; evaluate both.

### 11. Safe writes, retries, and ambiguous outcomes

A client timeout does not prove that a Snowflake statement failed. The server may have committed the write before the response was lost.

A robust pipeline should:
1. Assign a stable run/batch identifier and source boundary.
2. Persist the batch's intended input range and status.
3. Write to a deterministic staging area or use a deterministic target mutation keyed by business key and source version.
4. Commit target changes and durable in-database batch evidence together where the chosen transaction design allows it.
5. On retry, inspect durable batch evidence and reconcile target state before replaying.
6. Make duplicate input events harmless through deterministic ordering and idempotent mutation.
7. Reconcile source counts, accepted/rejected records, and target changes.

Do not claim that `save_as_table(mode="append")` or `MERGE` alone makes a pipeline idempotent. Idempotency depends on stable keys, deterministic source selection, delete semantics, transaction boundaries, and retry protocol.

### 12. Migrating from PySpark

The APIs may look familiar, but the execution models are not interchangeable.

- Snowpark DataFrames execute relational work in Snowflake; they do not create Spark executors.
- Do not translate Spark partition counts or repartition/coalesce calls mechanically. Revisit the physical data layout and Snowflake execution plan instead.
- Spark actions and Snowpark actions both matter, but their runtime, scheduling, caching, and data movement behavior differ.
- Do not assume a DataFrame has a stable row order unless an explicit ordering is applied.
- Replace Python row loops and RDD-style logic with SQL/Snowpark expressions where possible.
- Re-evaluate UDF serialization, dependency packaging, state, and runtime constraints.
- Revisit incremental writes, checkpointing, retries, and transaction semantics; Snowflake table writes do not inherit Spark sink guarantees.
- Benchmark on representative data and include warehouse cost, not just elapsed time.

### 13. Evaluation signals

- **Weak:** Treats Snowpark as local pandas, assumes Python code automatically runs distributed on warehouse nodes, or collects the entire source table to deduplicate it.
- **Competent:** Understands DataFrames, lazy evaluation, basic actions, and how to build a transformation.
- **Strong:** Keeps work set-based, uses deterministic windows, inspects generated SQL and Query Profile, chooses UDFs selectively, and tests correctness and replay.
- **Exceptional:** Explains the client/server boundary precisely, designs a reproducible deployment and integration-test strategy, handles ambiguous commits, and makes evidence-based performance/cost decisions.

**Red flags:** relying on incidental row order; using timestamps without tie-breakers for CDC; collecting unbounded data; assuming vectorization guarantees performance; assuming local package availability equals server-side availability; treating a successful statement as proof of business reconciliation; and mechanically porting Spark partition logic to Snowpark.

### 14. Authoritative references

- [Working with DataFrames in Snowpark Python](https://docs.snowflake.com/en/developer-guide/snowpark/python/working-with-dataframes)
- [Snowpark Python DataFrame API reference](https://docs.snowflake.com/en/developer-guide/snowpark/reference/python/latest/snowpark/api/snowflake.snowpark.DataFrame)
- [Calling functions and stored procedures](https://docs.snowflake.com/en/developer-guide/snowpark/python/calling-functions)
- [Creating Python UDFs with Snowpark](https://docs.snowflake.com/en/developer-guide/snowpark/python/creating-udfs)
- [Vectorized Python UDFs](https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-batch)
- [Designing Python UDFs](https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-designing)
- [Creating Python stored procedures](https://docs.snowflake.com/en/developer-guide/snowpark/python/creating-sprocs)
- [Query Profile](https://docs.snowflake.com/en/user-guide/ui-query-profile)
- [Query History](https://docs.snowflake.com/en/user-guide/ui-query-history)

---

## Progressive follow-up answers

These answers map to the 14 prompts and five challenge prompts in the [Snowpark Python question](../questions/06-snowflake-snowpark-python.md).

<a id="q-sf-sp-001-follow-ups"></a>

### Q-SF-SP-001 — Follow-up answers

1. **Snowpark DataFrame versus pandas/PySpark:** A Snowpark DataFrame is a lazy relational plan submitted to Snowflake for execution; a pandas DataFrame is local in-memory Python data; a PySpark DataFrame is a distributed Spark plan executed by a Spark cluster. Snowpark does not normally distribute Python row processing across a Spark-like executor fleet.
2. **Lazy operations and actions:** Transformations such as select/filter/join/group_by build a plan. Actions such as collect/count/show and writes such as save_as_table execute work. collect/to_pandas transfer result data to the client; count returns a scalar after server execution; show retrieves a bounded display sample; save_as_table submits a write operation.
3. **Where Python executes:** Local Snowpark code runs in the client process to construct/submit operations; Snowflake executes generated SQL in its engine. Python UDFs/UDTFs/stored procedures run in Snowflake-managed runtimes according to their deployment model. Writing a DataFrame chain in Python does not mean every row runs in a Python process.
4. **Deterministic latest event:** Use ROW_NUMBER partitioned by ORDER_ID and order by SOURCE_SEQUENCE descending, then EVENT_TS and EVENT_ID as documented tie-breakers. The source sequence should be unique/monotonic per order; if not, reject or quarantine unresolved ties rather than rely on arbitrary order.
5. **Inspect SQL and plans:** Use Snowpark's SQL/query-history facilities (for example, query history/query IDs and statement parameters), explain the DataFrame plan where supported, then inspect the executed statement in Query History and Query Profile for scan/pruning, join cardinality, spill, and operator time.
6. **Native expressions versus Python UDF:** Prefer native Snowpark functions/SQL for relational transformations because they remain in Snowflake's optimizer/execution engine. A Python UDF introduces a Python runtime boundary, serialization, package/runtime constraints, and potentially additional execution cost; use it when native expressions cannot express the required logic and measurement justifies it.
7. **Vectorized UDF:** Use vectorized UDFs for batch-oriented custom logic that benefits from Arrow/Pandas processing and cannot be expressed natively. Vectorization does not guarantee a speedup; batch size/resource behavior is managed by the runtime and must not be assumed fixed. Test memory, conversion overhead, and representative data.
8. **DataFrame/UDF/UDTF/procedure:** Use DataFrame/SQL for relational transformations; scalar UDF for one input row/value to one result; UDTF for zero-to-many row expansion; stored procedure for procedural orchestration and multi-step SQL/transaction work. Choose by semantic contract, execution boundary, and supported runtime.
9. **Large collect/to_pandas:** Both can move unbounded results to client memory and cause memory/network pressure. Filter/aggregate in Snowflake, use limit for diagnostics, or use bounded chunk/batch APIs where appropriate. Never collect millions of rows simply to run a Python loop that SQL can express.
10. **Dependencies and deployment:** A local client uses its local Python environment and connector/Snowpark packages. Server-side UDF/procedure code must use supported Snowflake Python runtime versions and packages, staged imports/artifacts, and package policies/allow-lists. Local availability does not imply server-side availability; pin and test dependencies for the target runtime.
11. **Testing without Snowflake:** Unit-test pure Python business rules, input validation, SQL construction, and deterministic tie-breaking with fixtures/mocks. A real Snowflake integration test is required for generated SQL, Snowpark API compatibility, data types, permissions, UDF execution, query profile, transactions, and write/retry behavior.
12. **Diagnose slowdown:** Compare generated SQL and query plans, Query Profile scan/pruning, row counts before/after joins, join strategy, spill, warehouse queueing/load, UDF operators/runtime, and data-volume/distribution changes. Keep cache conditions and warehouse size controlled in benchmarks.
13. **Safe writes/retries:** Assign a durable run/batch ID and deterministic source boundary; write to a staging table or idempotent target operation; persist commit evidence in Snowflake; on timeout, query that evidence and reconcile before retry. Do not treat a client exception as proof the statement rolled back.
14. **Migrate from PySpark:** Revisit partition assumptions (Snowflake manages physical execution), actions and lazy evaluation, ordering (undefined without ORDER BY), caching/persistence (not equivalent), Python execution (client versus server-side UDF/procedure), and sink/checkpoint/transaction semantics. Replace RDD/partition loops with relational Snowpark expressions where possible.

### Challenge prompt answers

- **Same SOURCE_SEQUENCE:** The source contract should guarantee uniqueness and monotonicity per order or provide a deterministic secondary sequence. Use EVENT_TS and immutable EVENT_ID as tie-breakers only if their precedence is contractually valid; otherwise quarantine the conflict.
- **collect() plus Python loop:** It transfers all selected rows from Snowflake to the client, consuming network bandwidth and client memory and bypassing set-based optimization. Use ROW_NUMBER() OVER (PARTITION BY ORDER_ID ORDER BY SOURCE_SEQUENCE DESC, ...) and filter to one row in Snowflake.
- **UDF 20% slower:** Retain it only if it implements required semantics unavailable natively or materially improves correctness/maintainability, and the measured end-to-end cost is acceptable. Compare equivalent inputs, cache state, warehouse, result correctness, and operational constraints; do not retain it based on assumptions.
- **Write succeeds, client times out:** Persist a stable run ID, source boundary, target batch marker, query ID where available, and reconciliation counts in Snowflake. On restart, inspect the marker and target state; repair audit status if commit succeeded rather than blindly append/re-run.
- **Fewer orders than expected:** Check one source winner per order, duplicate/missing EVENT_IDs, SOURCE_SEQUENCE ties, cancellation/delete semantics, NULL keys/amounts, join fan-out, and filters. Reconcile distinct order counts and customer aggregates to an independently computed source baseline.

