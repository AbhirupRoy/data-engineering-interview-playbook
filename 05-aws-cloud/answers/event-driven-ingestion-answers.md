# AWS Event-Driven Data Ingestion — Detailed Interview Answers

This file contains the detailed interviewer answers and follow-up answers for aws event-driven data ingestion. Candidate-facing prompts are in [AWS Event-Driven Data Ingestion — Interview Questions](../questions/event-driven-ingestion-questions.md).

---

<a id="q-aws-pipe-001"></a>

## Q-AWS-PIPE-001 — Design a Reliable Event-Driven Data Ingestion Pipeline on AWS

[Back to question](../questions/event-driven-ingestion-questions.md#q-aws-pipe-001)

### 1. Choose services by delivery and workload semantics

Do not start with a list of AWS services. Start with event rate, payload size, ordering scope, replay horizon, consumer count, latency target, and processing cost.

| Service | Good fit | Important engineering consideration |
|---|---|---|
| Amazon SQS | Decoupling producers and asynchronous workers; buffering bursts; work queues | Standard queues provide at-least-once delivery and best-effort ordering; consumers must be idempotent. Visibility timeout, retention, redrive/DLQ, and concurrency control matter. FIFO queues provide ordering/deduplication features within their documented scope, not a general exactly-once side-effect guarantee. |
| Kinesis Data Streams | High-volume ordered event streams, multiple consumers, replay within retention | Ordering is per shard/partition key, not global. Capacity mode, partition-key distribution, shard hot spots, retention, consumer lag, and enhanced fan-out affect design. |
| EventBridge | Routing discrete business/service events to multiple targets using rules and filtering | It is an event bus/router, not a substitute for a durable high-throughput ordered log or a work queue with consumer-controlled visibility. Design for retries and duplicate delivery. |

Use SQS when work items should be independently claimed and acknowledged by workers. Use Kinesis when consumers need an ordered sequence per partition key and the ability to replay retained records. Use EventBridge when the main problem is routing events to interested targets. Combining them is common: EventBridge can route a lifecycle event to SQS, while Kinesis carries the high-volume domain event stream.

### 2. Capture database changes with AWS DMS

AWS Database Migration Service can perform an initial load and/or ongoing change data capture from supported source databases. For CDC, the source database's transaction log position or equivalent change sequence is important for ordering and recovery.

A robust consumer should:
- Preserve source identity, primary key, operation type, commit/log sequence, and source commit timestamp.
- Apply changes in a deterministic order per business key using a source sequence, not arrival time alone.
- Treat duplicate delivery as expected and make sink updates idempotent.
- Retain delete tombstones or equivalent version state long enough to prevent an older update from resurrecting a deleted row.
- Reconcile source and target counts/positions and monitor replication latency.

DMS is a data movement/CDC service; it does not by itself define the target application's business merge semantics or guarantee that every downstream transformation is exactly once. Choose the DMS target endpoint based on the next consumer and the required ordering/replay model.

### 3. Handle S3 notifications as triggers, not as the dataset commit protocol

An S3 event notification identifies an object event. It is not a transaction over a multi-file dataset. Notifications can be delivered more than once and are not guaranteed to arrive in the order in which the object operations occurred.

The consumer should:
1. Parse the bucket, key, event type, and object version/sequence information available in the notification.
2. Fetch object metadata and verify that the object is complete and eligible for processing.
3. Use a stable idempotency key based on bucket/key plus version ID or another immutable object identity. Do not use only the object key if it can be overwritten. When bucket versioning is enabled, prefer the object version ID as the immutable object identity. When versioning is unavailable and notifications are used to maintain per-key state, compare the S3 event `sequencer` values to reject stale notifications. Sequencers are comparable only for events on the same object key; when their hexadecimal strings have different lengths, left-pad the shorter value with zeros before lexicographic comparison. Do not use them as a global ordering token.
4. Record processing state durably and make retries safe.
5. For multi-file batches, wait for an explicit manifest/commit marker rather than assuming that the first object notification means the whole dataset is ready.

S3 notifications can be sent to supported destinations such as SQS, SNS, Lambda, or EventBridge. A queue between notification and worker is useful when the processing rate is variable or downstream capacity must be controlled.

### 4. Keep Lambda focused; use distributed engines for distributed work

Lambda is useful for lightweight event validation, metadata lookup, routing, small bounded transformations, and starting or coordinating a larger job. It is not a substitute for Spark when a workload requires distributed joins, large shuffles, multi-terabyte scans, or long-running processing beyond Lambda's execution model.

A common pattern is:
- S3 notification or EventBridge event arrives.
- SQS buffers the work item.
- Lambda validates the event and starts a Glue job or EMR/EMR Serverless application, or a Step Functions workflow.
- Glue/EMR performs distributed transformation.
- The job writes to a staging prefix, validates the output, and publishes a manifest or table-format commit.
- A completion event is emitted for downstream consumers.

Avoid putting large data payloads in queue messages. Store data in S3 and pass immutable object references and metadata.

### 5. Orchestration: Step Functions versus event routing

Use Step Functions when a workflow has explicit stages, branching, waits, retries, catch paths, parallel work, and a durable execution history. It can coordinate Glue/EMR jobs, validation steps, and notifications.

Use EventBridge to react to events and route them to targets. Use SQS to buffer work and regulate consumption. They solve different problems.

Do not create one Step Functions execution per row or tiny record in a high-volume stream. That can create unnecessary orchestration cost and operational load. Orchestrate at the batch, partition, or meaningful business-workflow level; use streaming consumers for record-level continuous processing.

### 6. Retry, poison records, and partial batch failure

Retries are not proof of exactly-once processing. The same message or stream record may be delivered again after a timeout, worker crash, or ambiguous acknowledgement.

For SQS-triggered Lambda:
- Make processing idempotent.
- Configure visibility timeout to exceed the expected processing window with suitable margin.
- Use partial batch responses so successful messages are not unnecessarily retried when only some records fail.
- Configure a redrive policy and DLQ; alert on DLQ growth and define a safe redrive procedure.
- Bound Lambda concurrency to protect downstream databases and APIs.

For Kinesis-triggered Lambda:
- Understand that a failed batch can block progress on the affected shard while retries occur.
- Configure retry limits, maximum record age, batch bisection where appropriate, and an on-failure destination.
- Use partial batch response support when appropriate to report failed sequence numbers.
- Monitor iterator age and shard-level processing lag.

For Glue/EMR batch jobs, classify transient versus permanent errors, make output publication idempotent, and record run/batch identity. A job retry should not blindly append the same logical output again.

### 7. Backpressure and scaling

A queue absorbs bursts; it does not create unlimited downstream capacity. Monitor:
- SQS approximate age of oldest message, visible/in-flight message counts, and DLQ depth.
- Kinesis iterator age, incoming bytes/records, throttled reads/writes, and hot partition keys.
- Lambda concurrent executions, throttles, duration, errors, and event-source mapping behavior.
- Glue/EMR job queue time, startup time, run duration, retries, and worker utilization.
- S3 object arrival rate, small-file counts, publication latency, and failed validation.

Set concurrency based on downstream capacity, not solely on how quickly the trigger can scale. If the consumer falls behind, decide whether to add capacity, increase batching, optimize processing, or apply producer throttling. Verify that the chosen replay/retention window can cover the maximum expected recovery time.

### 8. S3 publication and data correctness

Do not let downstream consumers infer that a batch is committed by listing a prefix while a producer is still writing. Write to an immutable attempt prefix, validate schema and business counts, and publish a manifest or use a transactional table format/catalog commit. Consumers should read only committed manifests/table snapshots.

This complements the repository's [S3 safe-publication question](01-s3-object-storage-and-safe-publication-answers.md#q-aws-obj-001); it does not replace it. The key distinction is that event delivery starts work, while a commit protocol defines when a dataset is ready for readers.

### 9. Security and observability

Use workload-specific IAM roles with least privilege for source reads, queue/stream consumption, job submission, S3 writes, KMS decrypt/encrypt, and secret retrieval. Avoid placing credentials or sensitive payloads in event bodies, job arguments, or logs. Encrypt data in transit and at rest according to the data classification and service integration.

Propagate correlation identifiers: source object/version or CDC position, logical batch ID, attempt ID, workflow execution ID, and output manifest/table snapshot. This lets an engineer trace an event through the system without relying on timestamps alone.

### 10. Testing and evaluation

Test:
- Duplicate and out-of-order S3 notifications.
- Duplicate SQS messages and worker crash before acknowledgement.
- Partial batch failure where one message is invalid and the rest are valid.
- Poison-message redrive and safe replay from the DLQ.
- Kinesis hot partition keys, consumer throttling, and shard lag.
- DMS replay, source sequence ordering, and delete tombstones.
- Step Functions retry/catch behavior and ambiguous job completion.
- A job that writes files but fails before publishing its manifest.

- **Weak:** Uses Lambda for multi-terabyte Spark transformations, assumes queues deliver exactly once, or treats an S3 notification as proof that a dataset is complete.
- **Competent:** Selects services based on workload and describes basic retries and DLQs.
- **Strong:** Designs idempotent consumers, bounded concurrency, replay, CDC ordering, and explicit dataset publication.
- **Exceptional:** Explains per-shard ordering, partial batch semantics, backpressure, failure injection, correlation IDs, and cost/SLA trade-offs without claiming guarantees the services do not provide.

### References

- [Lambda event source mappings and at-least-once processing](https://docs.aws.amazon.com/lambda/latest/dg/invocation-eventsourcemapping.html)
- [Using Lambda with SQS, batching, visibility timeout, and partial batch responses](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html)
- [Using Lambda with Kinesis Data Streams](https://docs.aws.amazon.com/lambda/latest/dg/with-kinesis.html)
- [S3 event notification message structure and sequencer ordering](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html)
- [Automating AWS Glue with EventBridge](https://docs.aws.amazon.com/glue/latest/dg/automating-awsglue-with-cloudwatch-events.html)

---

## Progressive follow-up answers

These answers follow the numbering in the [event-driven ingestion question](../questions/02-event-driven-data-ingestion-and-orchestration.md).

<a id="q-aws-pipe-001-follow-ups"></a>

### Q-AWS-PIPE-001 — Follow-up answers

1. **SQS, Kinesis, EventBridge:** SQS is a managed queue for decoupled work distribution and competing consumers; Standard queues are at-least-once and best-effort ordering, while FIFO offers ordering/deduplication within its group contract. Kinesis Data Streams is a retained, replayable ordered log per shard with consumer fan-out and throughput/shard design. EventBridge routes events between producers/targets with filtering and integrations, but is not a long-lived ordered event log. Choose by replay, ordering, throughput, fan-out, retention, and consumer model.
2. **DMS CDC:** DMS reads database transaction logs and emits change records with source metadata/sequence information. Preserve the source log position/commit sequence and transaction ordering where provided. Consumers deduplicate by stable source transaction/record identity, apply changes in source order per key/partition, and detect gaps; event arrival order alone is not a source-of-truth ordering contract.
3. **S3 notifications:** Treat notifications as at-least-once triggers. Use bucket/key/version (and event sequencer where applicable) to identify an object event, check current object version/metadata, and use a durable idempotency ledger. Sequencers are comparable only for events on the same object key; do not use them as a global ordering key. Process immutable object versions and reconcile against inventory/listing for missed notifications.
4. **Lambda versus Glue/EMR:** Lambda is suited to short event handlers, validation/routing, lightweight metadata operations, and starting workflows. Glue/EMR handle distributed transformations and large shuffles/joins. Lambda's execution duration, memory, ephemeral storage, and concurrency model make it unsuitable as a replacement for multi-terabyte Spark processing.
5. **Step Functions:** Model a batch as a workflow with bounded stage-level tasks, retries/catches, timeouts, and compensation. Pass batch IDs and object references, not each data record. Use Map/Distributed Map only when per-item workflow execution is genuinely required and cost/concurrency are understood. Keep bulk data in S3/processing services.
6. **Retries, poison, DLQ, replay:** Retry transient failures with bounded exponential backoff/jitter; make handlers idempotent; separate permanent validation errors into quarantine/DLQ; preserve original payload and source identity; set visibility/retention to allow recovery; and provide controlled replay after correction. Use partial batch response where supported so one bad record does not force successful records to repeat.
7. **Backpressure:** Bound Lambda concurrency, event-source batch size, Kinesis shard/consumer throughput, Glue/EMR concurrent jobs, and downstream connections. Monitor queue age/iterator age and scale consumers based on lag and capacity; pause or throttle producers when necessary. Avoid retry storms and protect downstream databases with explicit concurrency limits.
8. **Idempotent S3 publication:** Write immutable attempt files, validate them, publish a manifest/commit marker conditionally, and make readers follow only committed manifests. Use deterministic batch IDs, versioned keys, conditional writes, and cleanup of unreferenced attempts. A successful object notification alone is not a dataset commit.
9. **Monitoring:** Track source CDC position/lag, S3 event age and notification failures, SQS visible/in-flight/oldest age, Kinesis iterator age and shard throttles, Lambda errors/throttles/duration/concurrency, Glue/EMR queue/startup/runtime, DLQ depth, rejected rows, manifest commits, and end-to-end freshness.
10. **Failure tests:** Inject duplicate/out-of-order notifications, DMS replay/gaps, worker crash before/after side effects, throttling, visibility timeout expiry, DLQ redrive, prolonged consumer outage, backlog catch-up, and manifest publication failure. Verify no missing/duplicate business effects and measure recovery time/cost.



---

<!-- Consolidated from 05-aws-cloud/answers/02-senior-aws-glue-production-grilling-answers.md; original answer content retained. -->

# Senior AWS Glue — Detailed Interviewer Answers and Evaluation Rubric
