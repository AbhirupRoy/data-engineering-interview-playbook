# Structured Streaming State, Watermarks, and Late Data — Detailed Answers

<a id="q-spark-stream-002"></a>

## Q-SPARK-STREAM-002 — Design a Stateful Structured Streaming Pipeline

[Back to question](../questions/03-structured-streaming-state-and-watermarks.md#q-spark-stream-002)

### 1. Start with the event-time contract

- **Event time** is when the business event occurred according to the event payload.
- **Ingestion time** is when the platform first accepted or persisted the event.
- **Processing time** is when a particular Spark micro-batch processes it.

For event-time analytics, use a validated event timestamp from the source. Preserve ingestion time separately for latency measurement and diagnosis. Define how missing, malformed, future-dated, and timezone-ambiguous timestamps are handled before they enter stateful operators.

A watermark is a progress estimate derived from observed event time and a configured delay threshold. It is not a wall-clock timer and does not mean Spark waits exactly 45 minutes after every event.

### 2. Watermarking and aggregation

A representative batch-mode query is:

~~~python
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

events = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "clicks")
    .load()
)

event_schema = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),
    StructField("page_id", StringType(), nullable=True),
])

parsed = events.select(
    F.from_json(
        F.col("value").cast("string"),
        event_schema,
    ).alias("event")
)

valid_events = parsed.select(
    F.col("event.event_id").alias("event_id"),
    F.col("event.event_time").alias("event_time"),
    F.col("event.page_id").alias("page_id"),
).filter(
    F.col("event_id").isNotNull()
    & F.col("event_time").isNotNull()
)

watermarked_events = valid_events.withWatermark("event_time", "45 minutes")

# Requires Spark 3.5.0 or later. The watermark bounds deduplication state;
# duplicate events outside the supported horizon are not guaranteed to be suppressed.
deduplicated_events = watermarked_events.dropDuplicatesWithinWatermark(["event_id"])

windowed_counts = (
    deduplicated_events
    .groupBy(
        F.window("event_time", "10 minutes"),
        F.col("page_id"),
    )
    .count()
)

query = (
    windowed_counts.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", output_path)
    .option("checkpointLocation", checkpoint_path)
    .start()
)
~~~

The example parses the Kafka value with an explicit schema and filters records missing required identity/time fields. A production pipeline should route malformed JSON, invalid timestamps, and semantically invalid events to a quarantine path with reason codes and source metadata before stateful processing. The output path and checkpoint path must be durable and unique to this query.

For event-time window aggregation, Spark can retain partial aggregates so late events can update older windows. With Append mode, a window is emitted only after Spark considers it final under the watermark. With Update mode, changed aggregate values can be emitted before finalization; the sink must support the resulting update semantics or the application must make writes idempotent. Complete mode retains the full result table and therefore does not permit watermark-based removal of aggregation state in the same way.

For watermark-based aggregation state cleanup, the watermark must be applied before the aggregation and to the same event-time column used by the aggregation/window. The output mode and operator must support cleanup. Verify the exact support matrix for the deployed Spark version.

### 3. The delay threshold is not a symmetric promise

Spark's documented guarantee is one-sided: data arriving within the configured delay relative to the latest event time processed is guaranteed not to be dropped by the watermark. Data later than that threshold is not guaranteed to be dropped; it may or may not still be processed depending on execution progress and trigger boundaries.

Therefore:
- Choose the delay from measured source-lateness distributions and the business correction policy.
- A larger delay can preserve more late data but retains more state and delays final Append output.
- A smaller delay reduces state and finalization latency but can exclude valid late events.
- Record late-event counts and provide a correction/backfill path if the business requires accepting events beyond the streaming SLA.

Do not equate a 45-minute watermark with a hard event-time cutoff that is guaranteed to reject every older record.

### 4. Deduplication is also stateful

If the source provides a stable event ID, use it as the deduplication key. With no watermark, Spark may need to retain identifiers indefinitely to suppress duplicates that could arrive at any future time. With a watermark and a defensible lateness bound, state can be bounded, but duplicates outside the guaranteed horizon may no longer be suppressed.

`dropDuplicatesWithinWatermark` is available from Spark 3.5.0. It requires a watermark on the input stream and bounds duplicate suppression using the configured event-time horizon; the watermark delay should exceed the maximum event-time distance expected between duplicate deliveries. In Append mode, Spark 3.5 supports chaining non-map-like stateful operations such as deduplication followed by aggregation, subject to the documented restrictions. For older Spark versions, use the documented watermark-plus-`dropDuplicates` pattern supported by that release, or split stateful stages into separate queries when necessary. Verify API availability and exact semantics against the deployed runtime.

Deduplication is not a substitute for sink idempotency. A restarted query, a new checkpoint, or a downstream retry can still cause repeated effects unless the sink commit protocol is replay-safe.

### 5. Multiple inputs and stream-stream joins

For a stream-stream join, both inputs generally need event-time constraints and watermarks so Spark can determine when old join state is no longer needed. Join conditions should bound the temporal relationship, not merely match a key forever.

When a query has multiple input streams, Spark computes a global watermark from the input watermarks. The default policy uses the minimum, which is conservative: a slow or stalled input can delay state cleanup for the whole query. Choosing the maximum lets the fastest stream advance cleanup, but can cause records from a slower stream to be dropped more aggressively. Treat this as a correctness decision, not a tuning switch.

### 6. State growth and observability

Monitor:
- Input rows and processing rate per trigger.
- Trigger duration and scheduling delay.
- Event-time watermark progression and idle/stalled sources.
- State rows, memory/bytes used, rows updated/removed, and rows dropped by watermark where exposed by the runtime.
- Checkpoint size and growth, state-store commit latency, and restart duration.
- Late-event distribution, duplicate rate, and output reconciliation.

Metric names and availability vary by Spark version and state-store provider. Use StreamingQueryProgress/state-operator metrics and the Spark UI rather than assuming one metric name exists everywhere.

If state grows unexpectedly, inspect watermark progress, key cardinality, deduplication horizon, missing event timestamps, skewed keys, and whether the chosen output mode requires retaining results. Increasing executor memory may postpone the failure without fixing unbounded state.

### 7. Checkpoint and recovery discipline

A checkpoint stores query progress and state needed for recovery. Treat it as durable state belonging to one logical query. Do not point two active queries at the same checkpoint directory, and do not delete it as a routine restart procedure.

Changes to sources, stateful operators, state schemas, or query semantics can be incompatible with an existing checkpoint. Plan such changes as a controlled migration: stop the old query, preserve its checkpoint for rollback/forensics, define the new query identity and state migration or replay strategy, and reconcile outputs. The exact compatibility rules depend on the operator and Spark version.

The checkpoint does not make an arbitrary sink transactional. Use an idempotent or transactional sink protocol and test failures between data writes and batch completion.

### 8. Testing strategy

Build deterministic event fixtures with:
- Events in the same 10-minute window.
- Out-of-order events within the 45-minute threshold.
- Events beyond the threshold.
- Repeated event IDs with different arrival times.
- Null, malformed, and future timestamps.
- A source that pauses while the other stream continues.
- A restart after output is written but before the batch is fully committed.

Use a controllable streaming test source or a bounded file source with explicit timestamps. Assert emitted rows by output mode, duplicate behavior, watermark movement, and state cleanup. Add failure-injection tests for sink replay and checkpoint recovery. A local test validates logic; it does not prove production throughput or state-store sizing.

### 9. Evaluation signals

- **Weak:** Treats the watermark as a timer, assumes it guarantees dropping every older event, or says checkpointing alone guarantees exactly-once output.
- **Competent:** Explains event time, late data, output modes, and why state must be bounded.
- **Strong:** Connects watermark placement, state cleanup, deduplication, stream-stream joins, and sink idempotency to the business lateness contract.
- **Exceptional:** Designs a measurable lateness policy, monitors state and watermark progress, tests restart/late-event boundaries, and plans checkpoint-compatible schema evolution.

### 10. Version and reference notes

The examples use the Structured Streaming DataFrame API. Check the API and operator support against the Spark version deployed by the employer. In particular, newer deduplication and arbitrary-state APIs are not available in every Spark 3.x release.

References:
- [Spark 3.5.10 Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html)
- [Spark Structured Streaming API guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)

---

## Interviewer calibration — event time, watermark and recovery

A senior candidate must state the business lateness contract before selecting a watermark. They should explain that a watermark is an event-time progress estimate used by stateful operators, not a timer that guarantees every event inside the delay is retained or every event outside it is immediately dropped at a wall-clock boundary.

Require the candidate to separate:
- event-time window semantics from processing-time trigger cadence;
- deduplication state from aggregate state;
- source replay/offset progress from state-store checkpointing;
- Spark's processing guarantees from the sink's commit/idempotency guarantees.

Ask them to walk through a restart after a sink-side partial failure and explain exactly how duplicate or missing effects are prevented. A checkpoint directory alone is not an exactly-once sink protocol.

## Progressive follow-up answers

These answers follow the numbered prompts in the [stateful Structured Streaming question](../questions/03-structured-streaming-state-and-watermarks.md).

<a id="q-spark-stream-002-follow-ups"></a>

### Q-SPARK-STREAM-002 — Follow-up answers

1. **Event, processing, and ingestion time:** Event time is when the business event occurred; processing time is when Spark processes it; ingestion time is when the platform first receives it. Use event time for business windows when the event timestamp is trustworthy and the requirement is based on when activity occurred. Retain ingestion/processing timestamps for latency, operations, and audit.
2. **Meaning of `withWatermark`:** It declares an event-time lateness threshold used by supported stateful operations to manage state and late data. A 45-minute delay is not a promise that every event older than exactly 45 minutes is immediately dropped; watermark advancement depends on observed event-time progress and query/operator semantics, and the watermark is a threshold rather than a wall-clock timer.
3. **Conditions for state cleanup:** The query must use an event-time stateful operator for which watermark-based cleanup is supported, the watermark must be attached to the appropriate event-time column and be able to advance, and the operator's state/timeout semantics must permit eviction. Verify behavior for the exact Spark release and operator; adding `withWatermark` alone does not bound arbitrary state.
4. **Append, Update, Complete:** Append emits rows only when the engine can consider them final under the aggregation/watermark semantics; Update emits changed aggregate rows; Complete emits the full result table each trigger and generally retains all aggregation state. Availability and restrictions vary by operator and sink. Choose based on downstream consumption and state/finality requirements.
5. **Deduplication by event ID:** Use the supported event-time deduplication API (for example, `dropDuplicatesWithinWatermark`, available in Spark 3.5 and later) or a stateful deduplication design keyed by event ID. A watermark can bound retained deduplication state only when the operation's semantics support it. Without an effective watermark/state eviction policy, the set of seen IDs can grow indefinitely. Check API availability in the deployed Spark version.
6. **Idle input and watermark progress:** Watermarks advance from observed event-time progress, not simply elapsed wall-clock time. An idle or stalled input can prevent progress and delay state cleanup; in multi-input queries the global watermark policy also matters. Monitor input rates, event-time maxima, watermark metrics, and state rows.
7. **Two-stream joins and multiple watermarks:** Each input may have its own watermark and event-time constraints. Spark computes a global watermark according to `spark.sql.streaming.multipleWatermarkPolicy`, commonly defaulting to `min` so the slowest stream protects data but can retain state longer. Choosing `max` lets the faster stream drive progress and can aggressively drop data from the slower stream. Validate the exact release behavior and business lateness contract before changing it.
8. **Metrics to monitor:** Track input rows/rates, processing rates and trigger duration, event-time watermark, state rows/bytes, rows updated/removed, state-store commit/restore latency, dropped-by-watermark rows where reported, batch failures/retries, and sink latency. Alert on growing state, stalled watermark, and processing falling behind input.
9. **Checkpoint deletion/reuse/schema changes:** Deleting a checkpoint loses progress/state and can cause source replay and duplicate effects unless the sink is replay-safe. Reusing one checkpoint for a different query is unsafe because query identity, offsets, and state belong to that query. Stateful operator/schema changes may be incompatible; plan a controlled migration or new checkpoint with replay/reconciliation and preserve the old checkpoint for rollback/forensics.
10. **Boundary and recovery tests:** Drive deterministic event-time inputs just inside, at, and outside the configured lateness boundary; include duplicate IDs, empty batches, idle periods, restart from the same checkpoint, and failure injection. Assert output-mode behavior, duplicate suppression, watermark movement, state cleanup, and sink idempotency. Test with the exact Spark version because watermark and deduplication API behavior can be version-specific.
