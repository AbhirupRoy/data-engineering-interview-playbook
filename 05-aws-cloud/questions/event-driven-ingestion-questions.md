# AWS Event-Driven Data Ingestion — Interview Questions

All aws event-driven data ingestion questions are grouped in this file. Detailed interviewer answers and follow-ups are in [AWS Event-Driven Data Ingestion — Detailed Answers](../answers/event-driven-ingestion-answers.md).

---

# AWS Event-Driven Data Ingestion and Orchestration — Interview Questions

<a id="q-aws-pipe-001"></a>

## Q-AWS-PIPE-001 — Design a Reliable Event-Driven Data Ingestion Pipeline on AWS

**Difficulty:** Senior  
**Category:** AWS data ingestion, messaging, and orchestration  
**Question type:** Architecture + failure analysis + service selection

**Primary question**

A business needs to ingest both database changes and files arriving in Amazon S3. Some sources produce a few thousand events per day; another produces a sustained high-volume event stream. Data must be validated, transformed using managed data-processing services, and published to a curated S3 data lake. The pipeline must tolerate duplicate notifications, retries, poison records, backlogs, and partial failures.

Design the pipeline using appropriate AWS services. Explain where you would use AWS DMS, Amazon Kinesis Data Streams, Amazon SQS, AWS Lambda, EventBridge, Step Functions, AWS Glue, or Amazon EMR—and where you would deliberately not use them.

**Progressive follow-ups**

1. When would you choose SQS, Kinesis Data Streams, or EventBridge? Explain queue semantics, ordered streams, replay/retention, fan-out, and throughput requirements.
2. How would you capture database CDC with AWS DMS? What is the role of the source log position/CDC sequence and how would consumers handle duplicates and out-of-order changes?
3. How would you process S3 object-created notifications safely when notifications can be duplicated or arrive out of order?
4. Which work belongs in Lambda, and which work belongs in Glue or EMR? Why is Lambda not a replacement for a distributed Spark job?
5. How would you use Step Functions to coordinate a multi-stage batch workflow without turning every data record into a workflow execution?
6. How would you handle retries, partial batch failures, poison messages, dead-letter queues, and replay?
7. How would you control concurrency and backpressure when the processing service is slower than the producer?
8. How would you make publication to S3 idempotent and prevent readers from seeing incomplete batches?
9. What would you monitor to distinguish source lag, queue backlog, transformation delay, and publication failure?
10. How would you test duplicate events, worker crashes, throttling, expired messages, and recovery from a prolonged backlog?

**Answer:** [Read the detailed answer](../answers/event-driven-ingestion-answers.md#q-aws-pipe-001)


---

<!-- Consolidated from 05-aws-cloud/questions/02-event-driven-data-ingestion-and-orchestration.md; original section content retained. -->
