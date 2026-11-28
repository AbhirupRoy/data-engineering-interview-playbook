# Snowflake Ingestion Patterns — Interview Questions

<a id="q-sf-load-001"></a>

## Q-SF-LOAD-001 — Choose Between COPY INTO, Snowpipe, and Snowpipe Streaming

**Difficulty:** Senior / Staff  
**Category:** Data ingestion architecture, reliability, streaming, and cost  
**Question type:** Architecture decision + incident troubleshooting

**Scenario**

A data platform receives three kinds of workloads:

- Hourly and daily Parquet/JSON exports delivered to cloud object storage, including occasional multi-terabyte backfills.
- Files arriving continuously throughout the day, where business users expect data shortly after files land.
- CDC events from a partitioned Kafka topic, where low latency and per-partition ordering matter.

Design an ingestion strategy using Snowflake. Explain when you would use bulk `COPY INTO`, Snowpipe, or Snowpipe Streaming. Cover architecture, latency, throughput, delivery semantics, duplicate prevention, backfills, malformed records, monitoring, security, and cost. Do not assume that a product's name guarantees exactly-once end-to-end processing.

**Progressive follow-ups**

1. What work does `COPY INTO` perform, and why is it usually the right choice for controlled bulk loads and backfills?
2. How does Snowpipe auto-ingest work from cloud storage? What do event notifications, a pipe, and Snowflake-managed compute each contribute?
3. Does Snowpipe guarantee file arrival order? What does its file load metadata actually deduplicate, and for how long?
4. What happens if a file is corrected and uploaded again under the same path and name? What if the pipe is recreated?
5. How would you safely backfill older files while Snowpipe is already running? Why can mixing bulk COPY and Snowpipe create duplicates?
6. What is the difference between Snowpipe Streaming's classic and high-performance architectures? Which would you choose for a new implementation?
7. Compare Named Channels and Elastic Channels. What are their ordering and delivery semantics?
8. A producer receives a timeout after appending a rowset. How do you decide whether to retry, and how do you prevent loss or duplicates?
9. With Named Channels, how should Kafka partition offsets, Snowflake committed offset tokens, producer checkpoints, and retained source records work together?
10. A channel checkpoint advances but some rows are rejected. Why is the checkpoint not proof that every row landed?
11. How would you handle schema evolution, poison records, partial files, and replay without silently losing rejected data?
12. Which metrics and history sources would you use to distinguish source-notification delay, Snowflake ingestion delay, processing errors, and query-visibility delay?
13. How would you estimate and compare the cost of bulk COPY, Snowpipe, and Snowpipe Streaming for the three workloads?
14. How would you roll out a new pipe definition or migrate a streaming client without creating a gap or reloading previously processed data?

**Answer:** [Read the detailed answer](../answers/04-snowflake-ingestion-patterns-answers.md#q-sf-load-001)
