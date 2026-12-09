# AWS Glue — Interview Questions

<a id="q-aws-glue-001"></a>
## Q-AWS-GLUE-001 — Choose Between Glue DynamicFrames and Spark DataFrames; Secure the Job
**Ask it directly:** “You have semi-structured S3 records with inconsistent field types and optional columns. You need to normalize them, join reference data, and publish a stable Parquet contract. Would you use DynamicFrames, DataFrames, or both? Walk me through the boundary you would choose, how you resolve ambiguous types, and how you prevent schema drift or security gaps from reaching production.”

**Difficulty:** Advanced | **Type:** Design, implementation, and operational reasoning

A Glue ETL job ingests semi-structured records from S3. Sources sometimes contain inconsistent types, optional fields, and schema drift. The job must normalize records, join reference data, write curated Parquet, and protect data throughout processing.

Explain when you would use a Glue DynamicFrame versus a Spark DataFrame, how you would handle ambiguous types and schema evolution, and how you would secure the job's data, logs, catalog metadata, and connections.

**Progressive follow-ups**
1. What capabilities does a DynamicFrame provide for semi-structured or inconsistent records, and what does a Spark DataFrame provide?
2. What does ResolveChoice do? When would you cast, project, relationalize, or convert to a DataFrame?
3. What can be lost or made harder when converting between the abstractions?
4. How would you define and validate a stable output schema rather than allowing source drift to silently change the contract?
5. How do Glue job bookmarks relate to incremental processing, and why are they not a substitute for sink idempotency?
6. How would you protect S3 input/output, temporary directories, Glue connections, and catalog resources with least privilege?
7. Distinguish encryption at rest, encryption in transit, and client-side encryption. Where do KMS policies and key grants matter?
8. What sensitive information can leak through logs, metrics, arguments, or exception messages?
9. How would you test schema drift, malformed records, retries, partial writes, and replay?
10. What evidence would you use to tune worker type/count, partitions, and shuffle behavior?

**Answer:** [Read the detailed answer](../answers/01-aws-glue-answers.md#q-aws-glue-001)

<a id="q-aws-glue-002"></a>
## Q-AWS-GLUE-002 — Design a Service-Agnostic PySpark Job That Can Move from Glue to EMR
**Ask it directly:** “We must run this PySpark workload on Glue now, but may move it later to EMR on EC2 or EMR Serverless without rewriting the business transformations. Design the code and deployment boundary. Show me what remains reusable, what is Glue-specific, and how you preserve incremental correctness when Glue bookmarks are no longer available.”

**Difficulty:** Expert | **Type:** Architecture, portability, migration, and implementation

You are asked to build a PySpark ETL application on AWS Glue today. The organization may later run the same workload on an Amazon EMR persistent cluster or EMR Serverless because of workload duration, dependency, cost, operational, or platform requirements.

Design the application so that its transformation logic is not tightly coupled to AWS Glue. Explain where you would use Spark DataFrames versus Glue DynamicFrames, how you would structure the code, and what would need to change when moving execution platforms.

Your design must address source and sink access, schema contracts, incremental processing, configuration, dependencies, Spark/runtime compatibility, logging/metrics, security, testing, and deployment.

**Progressive follow-ups**
1. Which operations belong in a reusable PySpark core, and which belong in a Glue/EMR-specific entry point or adapter?
2. Would you use DynamicFrames throughout the application, convert immediately to DataFrames, or use a hybrid? Explain the trade-offs and where DynamicFrames genuinely add value.
3. If the Glue job uses DynamicFrame reads with `transformation_ctx` and job bookmarks, what happens when the same application runs on EMR? How would you preserve incremental correctness?
4. How would you handle Glue Data Catalog access, S3 paths, JDBC/Snowflake connectors, temporary directories, and credentials without embedding Glue assumptions in transformation functions?
5. How would you package the application and dependencies so that Glue, EMR on EC2, and EMR Serverless can run compatible releases?
6. Which Spark/Python/Java/Scala/connector compatibility checks are required before moving from a Glue runtime to an EMR release?
7. How would you test the same transformation logic locally and in both managed runtimes? Which tests must run in the actual target service?
8. What would you change for deployment, resource configuration, logging, metrics, retries, orchestration, and operational recovery?
9. A candidate proposes replacing every DynamicFrame with a DataFrame and claims the job is now portable. What important Glue-specific dependencies may still remain?
10. Define a migration acceptance plan proving output equivalence, incremental correctness, performance, cost, and rollback readiness.

**Answer:** [Read the detailed answer](../answers/01-aws-glue-answers.md#q-aws-glue-002)

---

**Additional production scenario:** [Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting](05-glue-vpc-eni-cleanup-iam-cloudformation.md#q-aws-glue-003) is maintained as a separate discovery-led incident question with its own detailed answer.
