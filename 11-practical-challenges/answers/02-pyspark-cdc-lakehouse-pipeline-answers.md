# End-to-End PySpark CDC Pipeline — Detailed Answer

<a id="q-practical-spark-001"></a>

## Q-PRACTICAL-SPARK-001 — Build a Restartable, Skew-Aware PySpark CDC Pipeline

[Back to question](../questions/02-pyspark-cdc-lakehouse-pipeline.md#q-practical-spark-001)

### 1. What this exercise is testing

This is not simply a DataFrame API exercise. A strong candidate must preserve CDC semantics, define data-quality behavior, prevent join multiplication, reason about skew, test distributed transformations, and publish output safely.

The central correctness rule is:

> Select the latest event for each transaction first. Then interpret that event as an insert/update, delete, or invalid record.

Filtering delete events before deduplication can resurrect an older insert. Validating amount_raw before selecting the latest event can also cause an invalid latest revision to fall back to an older value without an explicit business rule.

### 2. Define the processing contract

For this worked solution:

- event_sequence is the authoritative revision order within transaction_id.
- event_id is stable and unique, and is a final deterministic tie-breaker.
- A latest D event means the transaction is no longer active.
- Invalid structural records are quarantined before windowing because they cannot be reliably assigned to a transaction.
- Amount validation happens after selecting the latest event and removing valid deletes.
- Unknown customer IDs are quarantined.
- The customer dimension must have exactly one row per customer_id.
- Aggregation uses the event_ts of the selected latest active event.
- The example uses UTC timestamps for reproducible date derivation. A real business contract must specify the timezone used to derive event_date.

If the source cannot guarantee event_sequence ordering or has conflicting payloads for the same transaction_id and sequence, add explicit conflict detection. Do not resolve semantic conflicts by sorting arbitrary strings.

### 3. Read multiple Parquet files from S3

Spark reads all matching Parquet objects under a prefix. Supply a schema when the source contract is known so the job does not need to infer it from a sample of files. Keep source fields nullable at the ingestion boundary when malformed/null records must be quarantined; enforce required-field rules in the validation transformation rather than declaring the raw schema non-nullable and potentially rejecting bad source data too early.

~~~python
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("transaction_id", LongType(), nullable=True),
    StructField("customer_id", LongType(), nullable=True),
    StructField("event_sequence", LongType(), nullable=True),
    StructField("operation", StringType(), nullable=True),
    StructField("event_ts", TimestampType(), nullable=True),
    StructField("amount_raw", StringType(), nullable=True),
])

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", LongType(), nullable=True),
    StructField("city", StringType(), nullable=True),
])

events = (
    spark.read
    .schema(EVENT_SCHEMA)
    .parquet("s3a://company-data/bronze/transaction-cdc/run_date=2026-01-02/")
)

customers = (
    spark.read
    .schema(CUSTOMER_SCHEMA)
    .parquet("s3a://company-data/reference/customers/current/")
)
~~~

The paths are illustrative. S3A access requires a compatible Hadoop AWS/S3A connector and a supported credential provider in the deployed Spark distribution. Prefer the workload IAM role or approved credential chain; never embed access keys in source code or committed Spark configuration.

For local tests, write fixture records to several small Parquet files in a temporary directory. The same transformation can then be exercised without AWS access. An S3 integration test should use a dedicated test prefix and the actual runtime's connector, identity, encryption, and access policies.

### 4. Implement deterministic CDC processing

The function returns two DataFrames: aggregates and quarantine.

~~~python
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform_cdc(
    events: DataFrame,
    customers: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Apply the transaction CDC contract and aggregate active records."""

    normalized = events.withColumn(
        "operation",
        F.upper(F.trim(F.col("operation"))),
    )

    structurally_valid = (
        F.col("event_id").isNotNull()
        & F.col("transaction_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("event_sequence").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("operation").isNotNull()
        & F.col("operation").isin("I", "U", "D")
    )

    structural_rejects = (
        normalized
        .filter(~structurally_valid)
        .withColumn("reject_reason", F.lit("INVALID_EVENT_STRUCTURE"))
    )

    valid_events = normalized.filter(structurally_valid)

    # A repeated event at the same transaction/revision is acceptable only
    # when its business payload is identical. Conflicting payloads at one
    # sequence have no defensible winner and must be quarantined.
    payload_versions = (
        valid_events
        .groupBy("transaction_id", "event_sequence")
        .agg(
            F.countDistinct(
                F.struct("customer_id", "operation", "event_ts", "amount_raw")
            ).alias("_payload_versions")
        )
        .filter(F.col("_payload_versions") > 1)
        .select("transaction_id", "event_sequence")
    )

    conflicting_rejects = (
        valid_events
        .join(payload_versions, ["transaction_id", "event_sequence"], "inner")
        .withColumn("reject_reason", F.lit("CONFLICTING_CDC_SEQUENCE"))
    )

    # If the latest sequence itself conflicts, do not fall back to an older
    # insert/update: that would resurrect stale state. Older conflicts can
    # be quarantined while a later unambiguous revision remains usable.
    latest_sequences = (
        valid_events
        .groupBy("transaction_id")
        .agg(F.max("event_sequence").alias("_latest_sequence"))
    )
    latest_conflict_transactions = (
        payload_versions
        .join(
            latest_sequences,
            (payload_versions.transaction_id == latest_sequences.transaction_id)
            & (payload_versions.event_sequence == latest_sequences._latest_sequence),
            "inner",
        )
        .select(payload_versions.transaction_id)
        .distinct()
    )

    unambiguous_events = (
        valid_events
        .join(payload_versions, ["transaction_id", "event_sequence"], "left_anti")
        .join(latest_conflict_transactions, ["transaction_id"], "left_anti")
    )

    # event_sequence is the business ordering. event_ts and event_id only
    # make identical same-sequence replays deterministic.
    latest_per_transaction = Window.partitionBy("transaction_id").orderBy(
        F.col("event_sequence").desc(),
        F.col("event_ts").desc(),
        F.col("event_id").desc(),
    )

    latest_events = (
        unambiguous_events
        .withColumn("_event_rank", F.row_number().over(latest_per_transaction))
        .filter(F.col("_event_rank") == 1)
        .drop("_event_rank")
    )

    # Apply the winning CDC operation only after deduplication.
    active_events = latest_events.filter(F.col("operation") != "D")

    # TRY_CAST returns NULL for malformed/overflowing values rather than
    # failing the complete job, including when ANSI mode is enabled.
    typed_events = active_events.withColumn(
        "amount",
        F.expr("try_cast(trim(amount_raw) AS DECIMAL(18, 2))"),
    )

    invalid_amounts = typed_events.filter(F.col("amount").isNull())
    amount_rejects = (
        invalid_amounts
        .drop("amount")
        .withColumn("reject_reason", F.lit("INVALID_OR_OVERFLOWING_AMOUNT"))
    )

    valid_amounts = typed_events.filter(F.col("amount").isNotNull())

    # A duplicate dimension key would multiply matching fact rows. Fail
    # explicitly rather than allowing totals to be silently inflated.
    if customers.filter(F.col("customer_id").isNull()).limit(1).count():
        raise ValueError("Customer dimension contains a null customer_id")

    duplicate_customer_keys = (
        customers
        .groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate_customer_keys:
        raise ValueError("Customer dimension contains duplicate customer_id values")

    customer_lookup = customers.select(
        F.col("customer_id").alias("_dimension_customer_id"),
        F.col("city"),
    )

    joined = valid_amounts.join(
        customer_lookup,
        valid_amounts.customer_id == customer_lookup._dimension_customer_id,
        how="left",
    )

    unknown_customers = joined.filter(
        F.col("_dimension_customer_id").isNull()
    )
    unknown_customer_rejects = (
        unknown_customers
        # Keep the same raw source columns as the structural and amount
        # quarantine branches; do not leak the parsed amount column into
        # only one branch of the union.
        .select(*normalized.columns)
        .withColumn("reject_reason", F.lit("UNKNOWN_CUSTOMER_ID"))
    )

    matched = joined.filter(F.col("_dimension_customer_id").isNotNull())

    aggregates = (
        matched
        .withColumn("event_date", F.to_date("event_ts"))
        .groupBy("event_date", "city")
        .agg(
            F.count(F.lit(1)).alias("transaction_count"),
            F.sum("amount").alias("total_amount"),
        )
    )

    quarantine = (
        structural_rejects
        .unionByName(conflicting_rejects)
        .unionByName(amount_rejects)
        .unionByName(unknown_customer_rejects)
    )

    return aggregates, quarantine
~~~

**Important production considerations**

- The dimension uniqueness checks trigger Spark actions. For a very large dimension, enforce uniqueness in an upstream quality gate or validated dimension publication process rather than rescanning it in every fact job.
- Conflicting payloads for the same transaction_id and event_sequence are detected and quarantined before row_number. If the latest sequence conflicts, the transaction is excluded rather than falling back to an older revision (which could resurrect stale state). A conflict in an older, superseded sequence is quarantined while a later unambiguous revision can still be used. event_ts and event_id only break ties among identical payload replays; they do not invent business precedence for conflicting revisions.
- try_cast deliberately converts invalid amounts to NULL so they can be quarantined. It does not define whether a negative amount is valid; that is a separate business rule.
- A NULL city is not automatically an unknown customer. Decide whether a known customer with no city is allowed, rejected, or mapped to a governed unknown-city value.
- The left join makes unknown customer IDs observable. An inner join would silently drop them.

### 5. Expected result for the supplied sample

After selecting the latest event per transaction:

- Transaction 100 contributes 12.00, not 10.00.
- Transaction 101 contributes 5.00.
- Transaction 102 contributes 7.00.
- Transaction 103 is removed because its latest event is D.
- Transaction 104 is quarantined because amount_raw is malformed.
- Transaction 105 is quarantined because customer 999 is absent from the dimension.
- Transaction 106 contributes 3.00.

Expected aggregate:

| event_date | city | transaction_count | total_amount |
|---|---|---:|---:|
| 2026-01-01 | Kolkata | 3 | 24.00 |
| 2026-01-02 | Pune | 1 | 3.00 |

The expected quarantine categories are INVALID_OR_OVERFLOWING_AMOUNT and UNKNOWN_CUSTOMER_ID. Add a null transaction/customer key to verify INVALID_EVENT_STRUCTURE and CONFLICTING_CDC_SEQUENCE.

### Minimal job entry point

The following wrapper connects the input reads, transformation, and two output datasets. The attempt ID should be unique for each execution attempt; the orchestrator publishes a run-level pointer only after both writes and validation succeed.

~~~python
import argparse
import re

from pyspark.sql import SparkSession


def run_pipeline(
    spark: SparkSession,
    events_path: str,
    customers_path: str,
    output_root: str,
    run_id: str,
    attempt_id: str,
) -> str:
    # Keep timestamp-to-date derivation deterministic for this UTC example.
    # Use the business timezone here if event_date is defined in another zone.
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # Treat run IDs as path components, not arbitrary path fragments.
    safe_token = re.compile(r"[A-Za-z0-9_-]{1,64}")
    if not safe_token.fullmatch(run_id) or not safe_token.fullmatch(attempt_id):
        raise ValueError("run_id and attempt_id must be safe path tokens")

    events = spark.read.schema(EVENT_SCHEMA).parquet(events_path)
    customers = spark.read.schema(CUSTOMER_SCHEMA).parquet(customers_path)

    aggregates, quarantine = transform_cdc(events, customers)

    attempt_path = (
        f"{output_root.rstrip('/')}/run_id={run_id}/attempt_id={attempt_id}"
    )

    # Do not overwrite a previous attempt. A failed attempt remains
    # unpublished and can be investigated or cleaned up by retention policy.
    (
        aggregates.write
        .mode("errorifexists")
        .format("parquet")
        .partitionBy("event_date")
        .save(f"{attempt_path}/aggregates")
    )
    (
        quarantine.write
        .mode("errorifexists")
        .format("parquet")
        .save(f"{attempt_path}/quarantine")
    )

    return attempt_path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", required=True)
    parser.add_argument("--customers", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("transaction-cdc-aggregation")
        .getOrCreate()
    )
    try:
        completed_attempt_path = run_pipeline(
            spark=spark,
            events_path=args.events,
            customers_path=args.customers,
            output_root=args.output_root,
            run_id=args.run_id,
            attempt_id=args.attempt_id,
        )
        print(f"Output written to unpublished attempt: {completed_attempt_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
~~~

Example invocation:

~~~bash
spark-submit pipeline.py \
  --events s3a://company-data/bronze/transaction-cdc/run_date=2026-01-02/ \
  --customers s3a://company-data/reference/customers/current/ \
  --output-root s3a://company-data/silver/daily-city-transactions \
  --run-id 2026-01-02 \
  --attempt-id attempt-001
~~~

This wrapper deliberately does not create the final publication marker. The orchestration layer must validate both outputs and publish a manifest/pointer using a conditional or transactional operation. Readers must ignore attempt paths that are not referenced by a successful run-level publication record.

### 6. Write partitioned output with a publication contract

For a one-off local exercise, a direct write is enough to inspect the result:

~~~python
(
    aggregates
    .write
    .mode("overwrite")
    .format("parquet")
    .partitionBy("event_date")
    .save(output_path)
)
~~~

For a production object-store workflow, do not assume overwriting a directory is an atomic multi-object transaction. Prefer a unique run-specific prefix, for example:

~~~text
s3a://company-data/silver/daily-city-transactions/run_id=2026-01-02T010000Z/
~~~

A safer publication sequence is:

1. Write aggregates and quarantine output to a new run-specific staging prefix.
2. Validate row counts, aggregate control totals, schema, and expected partition coverage.
3. Write a manifest containing run ID, source range, output paths, counts, and validation status.
4. Publish a small commit marker or update a catalog/metadata pointer using a conditional or transactional operation.
5. Make downstream readers consume only runs with a valid publication marker.
6. Retain or clean up abandoned staging prefixes according to an explicit retention policy.

A marker is useful only if writer and readers follow the same protocol. For concurrent writers, use conditional creation, a transactional table format, or another store-native coordination mechanism. A plain existence check followed by a write is not an atomic lock.

partitionBy("event_date") controls directory layout. It does not guarantee one file per date or a target file size. The number of files depends on writer tasks and row distribution. Avoid partitioning by high-cardinality customer_id; that can create excessive directories and small files.

### 7. Diagnose skew and choose a join strategy

The scenario says a few customer IDs dominate the fact data. Do not immediately add repartition(500, "customer_id") or salting.

Use this decision sequence:

1. **Measure key distribution.** Count rows by customer_id on a representative sample or use source statistics. Identify hot keys and their share of data.
2. **Inspect dimension size and uniqueness.** If the dimension is genuinely small enough to fit in executor memory with safe headroom, a broadcast join may avoid shuffling the fact side. Do not force broadcast based only on row count; inspect serialized size and executor memory.
3. **Inspect the physical plan.** Use joined.explain("formatted") or inspect the joined DataFrame before aggregation. Look for broadcast hash join versus sort-merge join, exchanges, and adaptive plan changes.
4. **Use AQE where applicable.** Spark 3.x AQE can use runtime statistics and split skewed shuffle partitions for supported shuffled join strategies when adaptive execution and skew-join handling are enabled. Verify effective settings and the final adaptive plan; enabled configuration does not prove the problematic stage was optimized.
5. **Use manual salting only when evidence justifies it.** For a hot-key join, salt fact rows deterministically and expand matching dimension rows across the same salt values. Salting only one side loses matches. Replication increases dimension-side work and must preserve join multiplicity.
6. **Check aggregation separately.** The city/date aggregation has a different key distribution from the customer join. Do not assume fixing join skew fixes every downstream shuffle.

Useful Spark UI evidence includes:
- Input bytes and records by stage.
- Shuffle read/write bytes and records.
- Task duration distribution, especially median versus maximum.
- Spill to memory/disk and peak execution memory.
- Executor GC time, failed tasks, executor loss, and retries.
- Output file count and compressed file sizes.

A long-tail task is a clue, not proof of skew. Correlate task input/shuffle sizes with key distribution and the physical plan.

See the official [Spark 3.5.9 configuration reference](https://spark.apache.org/docs/3.5.9/configuration.html), [Spark SQL performance tuning guide](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html), and [ANSI compliance guide](https://spark.apache.org/docs/3.5.8/sql-ref-ansi-compliance.html) for AQE, skew-join behavior, and `try_cast` semantics.

### 8. Partition sizing and file layout

There is no universally correct shuffle partition count. Choose it from input bytes and file sizes, available executor cores and concurrent tasks, expected post-shuffle volume, target task duration, spill, key-frequency distribution, output file size, and downstream query patterns.

Avoid both extremes:
- Too few partitions: low parallelism, long-running tasks, and large per-task memory pressure.
- Too many partitions: scheduler overhead, tiny shuffle blocks, and small output files.

repartition() causes a shuffle; coalesce() may reduce partitions without a full shuffle but can create uneven work. Use them only after observing the existing partition layout and execution metrics.

### 9. Pytest strategy

Keep unit tests small and deterministic. A local Spark fixture can be defined in tests/conftest.py:

~~~python
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("pyspark-cdc-interview-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
~~~

A representative test should assert exact output and quarantine behavior:

~~~python
from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline import transform_cdc


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("transaction_id", LongType(), True),
    StructField("customer_id", LongType(), True),
    StructField("event_sequence", LongType(), True),
    StructField("operation", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("amount_raw", StringType(), True),
])

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", LongType(), True),
    StructField("city", StringType(), True),
])


def test_cdc_dedup_delete_and_quarantine(spark):
    events = spark.createDataFrame([
        ("e001", 100, 42, 1, "I", datetime(2026, 1, 1, 10), "10.00"),
        ("e002", 100, 42, 2, "U", datetime(2026, 1, 1, 11), "12.00"),
        ("e003", 101, 42, 1, "I", datetime(2026, 1, 1, 12), "5.00"),
        ("e004", 102, 7, 1, "I", datetime(2026, 1, 1, 13), "7.00"),
        ("e005", 103, 9, 1, "I", datetime(2026, 1, 2, 9), "8.00"),
        ("e006", 103, 9, 2, "D", datetime(2026, 1, 2, 10), None),
        ("e007", 104, 7, 1, "I", datetime(2026, 1, 2, 11), "invalid"),
        ("e008", 105, 999, 1, "I", datetime(2026, 1, 2, 12), "4.00"),
        ("e009", 106, 9, 1, "I", datetime(2026, 1, 2, 13), "3.00"),
    ], schema=EVENT_SCHEMA)

    customers = spark.createDataFrame([
        (42, "Kolkata"),
        (7, "Kolkata"),
        (9, "Pune"),
    ], schema=CUSTOMER_SCHEMA)

    aggregates, quarantine = transform_cdc(events, customers)

    actual = {
        (row.event_date.isoformat(), row.city): (
            row.transaction_count,
            row.total_amount,
        )
        for row in aggregates.collect()
    }

    assert actual == {
        ("2026-01-01", "Kolkata"): (3, Decimal("24.00")),
        ("2026-01-02", "Pune"): (1, Decimal("3.00")),
    }

    reasons = {
        row.reject_reason
        for row in quarantine.select("reject_reason").distinct().collect()
    }
    assert reasons == {
        "INVALID_OR_OVERFLOWING_AMOUNT",
        "UNKNOWN_CUSTOMER_ID",
    }


def test_duplicate_customer_dimension_fails(spark):
    # Empty events isolate the dimension-key contract for this test.
    events = spark.createDataFrame([], schema=EVENT_SCHEMA)
    customers = spark.createDataFrame([
        (42, "Kolkata"),
        (42, "Pune"),
    ], schema=CUSTOMER_SCHEMA)

    try:
        transform_cdc(events, customers)
    except ValueError as exc:
        assert "duplicate customer_id" in str(exc)
    else:
        raise AssertionError("Expected duplicate dimension key to fail")
~~~

Additional tests worth adding:
- Null transaction_id/customer_id/event_sequence/event_ts/event_id.
- Unsupported operation values and whitespace/lowercase operations.
- Conflicting payloads with the same transaction_id and event_sequence; verify they are quarantined with CONFLICTING_CDC_SEQUENCE.
- Amount overflow and negative amounts according to the business contract.
- A known customer with null city.
- Empty input and multiple Parquet input files.
- Re-running the same run ID and verifying the publication protocol does not duplicate output.

Do not use collect() for production data. It is acceptable in these tests because fixtures are deliberately tiny.

### 10. Integration and performance validation

1. Run unit tests with local[2] and tiny deterministic fixtures.
2. Write the fixture into multiple Parquet files and test the actual Parquet reader path.
3. Run an integration test against a dedicated S3 test prefix using the deployed S3A connector and workload identity.
4. Verify output schema, row counts, aggregate control totals, quarantine counts, and publication marker.
5. Re-run with the same source range to test idempotency and recovery.
6. Run a representative scale test with realistic file sizes and skew distribution.
7. Compare physical plans, task metrics, shuffle/spill, output file sizes, runtime, and compute cost.

Capture both the logical contract and performance baseline. A faster run is not an improvement if it changes CDC semantics, drops unknown keys silently, or publishes incomplete output.

### 11. Candidate evaluation

- **Weak:** Reads Parquet, drops duplicates, joins, and writes output without explaining CDC ordering, deletes, data quality, or skew.
- **Competent:** Implements deterministic latest-event selection, delete handling, typed amounts, dimension validation, and expected-output tests.
- **Strong:** Explains join strategy, AQE, task-level skew diagnosis, output file layout, quarantine policy, and safe publication.
- **Exceptional:** Designs explicit conflict detection, idempotent run publication, failure-injection tests, measurable performance experiments, and operational recovery.

**Red flags**
- Filtering delete events before selecting the latest event.
- Using dropDuplicates without defining which CDC revision wins.
- Casting malformed values to zero.
- Using an inner join and silently losing unknown customer IDs.
- Allowing duplicate dimension keys to multiply fact rows.
- Broadcasting a dimension without measuring its size and executor memory.
- Salting only the fact side of a join.
- Treating checkpointing or a successful Spark write as proof that the complete pipeline was published exactly once.
- Calling collect() on the production dataset.
- Claiming performance improvement without comparing plans and metrics.

---

## Progressive follow-up answers

These answers follow the 11 prompts in the [PySpark CDC pipeline exercise](../questions/02-pyspark-cdc-lakehouse-pipeline.md).

<a id="q-practical-spark-001-follow-ups"></a>

### Q-PRACTICAL-SPARK-001 — Follow-up answers

1. **Dedup before delete and amount validation:** First validate structural identity/version/operation enough to establish event order, then collapse exact replays and detect conflicting payloads at the same transaction/version. Select the latest event before applying its operation. A latest delete has no amount requirement; validating amount first would wrongly quarantine a valid delete or let an older insert survive.
2. **Conflicting payloads at same sequence:** Quarantine/reject the transaction key as a source-contract violation. Do not select by event_id when business payloads conflict; event_id is only a stable replay tie-breaker for identical payloads.
3. **Duplicate customer key:** Run a uniqueness gate on customer_id before joining and fail/quarantine the dimension snapshot if duplicates exist. Compare row counts and aggregate totals before/after join to detect fan-out.
4. **Broadcast customer dimension:** Broadcast only when measured serialized/deserialized size fits executor memory under realistic concurrency and the plan confirms a broadcast join is selected. Consider memory overhead, concurrent tasks, and dimension growth; small on disk is not sufficient evidence.
5. **Diagnose hot customer:** Inspect key-frequency distribution, task input rows/bytes, duration percentiles, shuffle read, spill, skewed partitions, executor GC, and physical plan exchanges. One or few outlier tasks indicate key skew.
6. **AQE versus salting:** AQE skew-join handling can split skewed shuffle partitions for supported join patterns when enabled and thresholds are met. Manual salting is justified only when measured hot keys remain a bottleneck and the operation can be safely decomposed/re-aggregated. Do not salt ordered CDC selection without preserving per-key sequence.
7. **Why repartition(customer_id) may worsen skew:** Hash partitioning sends all rows for the same hot customer to one partition; it balances distinct keys, not the rows within a single key. Salting or pre-aggregation may help only when semantics allow it.
8. **Shuffle partitions/output files:** Start from input bytes, expected post-shuffle bytes, cluster parallelism, target task duration, and output file size. Measure partition-size distribution and avoid both huge tasks and excessive tiny files. AQE may coalesce/split supported partitions.
9. **Files written before run commit:** Treat them as an uncommitted attempt under a unique run prefix. Readers ignore them until manifest/pointer publication succeeds. Retry validates/reuses or abandons the attempt; cleanup removes only unreferenced files.
10. **Local and S3 tests:** Unit-test pure transforms with local Spark and deterministic schemas/fixtures. Integration-test IAM, S3 paths, object consistency/preconditions, actual file publication, and permissions in an isolated AWS account/bucket. Mocks do not prove cloud policy behavior.
11. **Metrics:** Retain input/output/quarantine counts, duplicate/conflict counts, per-stage duration, task skew, shuffle read/write, spill, GC, executor failures, file counts/sizes, scanned bytes, run cost, and publication status.

