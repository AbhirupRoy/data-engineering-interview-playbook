# Structured Streaming State, Watermarks, and Late Data — Interview Questions

<a id="q-spark-stream-002"></a>

## Q-SPARK-STREAM-002 — Design a Stateful Structured Streaming Pipeline
**Ask it directly:** “You process clickstream events into 10-minute event-time aggregates. Events can be duplicated, arrive out of order, and be as much as 45 minutes late. Design the watermark, deduplication, state and output strategy. Explain what happens to late events at the boundary and how you prove state remains bounded after restart.”

**Difficulty:** Senior  
**Category:** Structured Streaming correctness and state management  
**Question type:** Scenario + implementation + failure analysis

**Primary question**

A PySpark Structured Streaming pipeline consumes clickstream events. Events can arrive out of order, be duplicated, and arrive up to 45 minutes after their event time. The pipeline must produce 10-minute event-time aggregates and suppress duplicate event IDs without allowing state to grow without bound.

Explain how you would design the query, choose a watermark, define output semantics, and validate correctness under late arrival, replay, and failure.

**Progressive follow-ups**

1. Distinguish event time, processing time, and ingestion time. Which timestamp should define the business window and why?
2. What does `withWatermark` represent? Does a 45-minute watermark mean every event older than 45 minutes is always dropped?
3. What conditions must hold for watermarking to clean aggregation state?
4. How do Append, Update, and Complete output modes change what is emitted and what state must be retained?
5. How would you deduplicate by event ID? What state is retained with and without a watermark?
6. How would a stalled or idle input affect watermark progress and state cleanup?
7. What changes when two streams with different watermark delays are joined? What is the default multiple-watermark policy, and what is the trade-off of choosing the maximum?
8. Which state-store and streaming-query metrics would you monitor?
9. What happens if the checkpoint directory is deleted, reused by another query, or the state schema changes?
10. How would you test late events just inside and outside the allowed delay, duplicate IDs, empty micro-batches, restart, and state growth?

**Answer:** [Read the detailed answer](../answers/03-structured-streaming-state-and-watermarks-answers.md#q-spark-stream-002)
