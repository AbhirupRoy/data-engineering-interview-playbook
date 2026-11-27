# API Ingestion and Framework Design — Interview Questions

<a id="q-ing-api-001"></a>

## Q-ING-API-001 — Build a Reliable Multi-API Extractor

**Difficulty:** Advanced  
**Category:** API ingestion  
**Question type:** Design + implementation

**Primary question**

You need to fetch data from five APIs, transform the responses into a common schema, and load the results into a data platform. Design the extraction workflow, including pagination, authentication, rate limiting, retries, partial failures, and observability.

**Follow-ups**

1. How do you isolate source-specific API behavior from common orchestration?
2. What is the retry policy for 429, 5xx, timeout, and permanent 4xx responses?
3. How do you prevent one slow source from blocking all other sources?
4. What does a checkpoint represent?
5. How do you handle schema drift and malformed records?
6. What is the failure contract if four sources succeed and one fails?

**Answer:** [Read the detailed answer](../answers/01-api-ingestion-reliability-and-framework-design-answers.md#q-ing-api-001)

<a id="q-ing-api-002"></a>

## Q-ING-API-002 — Incremental API Extraction Without Losing or Duplicating Data

**Difficulty:** Senior  
**Category:** Incremental ingestion and recovery  
**Question type:** Scenario + design

**Primary question**

An API exposes records with an `updated_at` timestamp and cursor-based pagination. Design an incremental extraction strategy that tolerates late updates, pagination changes, retries, and process crashes.

**Follow-ups**

1. Why is using the maximum timestamp from the last successful run risky?
2. How would you use an overlap window?
3. What if the API does not provide a stable sort order?
4. How do you make sink writes idempotent?
5. How do you advance a watermark only after durable publication?
6. How would you backfill a historical range safely?

**Answer:** [Read the detailed answer](../answers/01-api-ingestion-reliability-and-framework-design-answers.md#q-ing-api-002)

<a id="q-ing-fw-001"></a>

## Q-ING-FW-001 — Design a Metadata-Driven Ingestion Framework

**Difficulty:** Senior  
**Category:** Framework architecture  
**Question type:** System design

**Primary question**

Design a metadata-driven Python/PySpark ingestion framework that supports multiple source types and target systems. Explain how configuration, source adapters, transformations, validation, checkpoints, retries, and observability fit together.

**Follow-ups**

1. Which behavior belongs in metadata and which belongs in code?
2. How do you version and validate configuration?
3. How do you prevent a configuration change from silently changing data semantics?
4. How do you support source-specific exceptions without turning the framework into a collection of special cases?
5. How do you test the framework independently of external systems?
6. How would you support safe backfills and schema evolution?

**Answer:** [Read the detailed answer](../answers/01-api-ingestion-reliability-and-framework-design-answers.md#q-ing-fw-001)

<a id="q-ing-db-001"></a>

## Q-ING-DB-001 — Full Load Versus Incremental Load and CDC

**Difficulty:** Advanced  
**Category:** Database ingestion  
**Question type:** Design + trade-offs

**Primary question**

Compare full extraction, timestamp-based incremental extraction, log-based CDC, and snapshot-based extraction. For each, explain correctness assumptions, source impact, recovery, and when it is appropriate.

**Follow-ups**

1. What if the source update timestamp can be backdated?
2. How do deletes propagate?
3. How do you establish a consistent extraction boundary?
4. How do you detect missing changes?
5. What reconciliation is required after a backfill?

**Answer:** [Read the detailed answer](../answers/01-api-ingestion-reliability-and-framework-design-answers.md#q-ing-db-001)
