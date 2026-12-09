# Amazon EMR and EMR Serverless — Interview Questions

All amazon emr and emr serverless questions are grouped in this file. Detailed interviewer answers and follow-ups are in [Amazon EMR and EMR Serverless — Detailed Answers](../answers/emr-answers.md).

---

# EMR and EMR Serverless — Interview Questions

<a id="q-aws-emr-001"></a>

## Q-AWS-EMR-001 — Operate and Optimize a Large-Scale PySpark Workload on EMR

**Difficulty:** Senior  
**Category:** Managed Spark operations and cost  
**Question type:** Scenario + architecture + troubleshooting

**Primary question**

A daily PySpark pipeline processes several terabytes from S3, performs joins and aggregations, and publishes curated Parquet data. Runtime and cost have increased even though the business logic has barely changed. The team is considering moving from EMR on EC2 to EMR Serverless.

Explain how you would diagnose the existing workload, choose the execution model, size and configure resources, and improve cost without compromising the SLA or correctness.

**Progressive follow-ups**

1. Which workload characteristics would make you choose EMR on EC2, EMR Serverless, or another execution model?
2. What is the difference between cluster provisioning time, application startup time, Spark driver/executor startup, and actual task execution time?
3. How do executor cores, executor memory, memory overhead, parallelism, and input partition sizes interact?
4. When can dynamic allocation help, and what must be configured for executors to be safely removed?
5. How would you use Spot capacity? Which workloads and stages are more tolerant of interruption?
6. What would you inspect in the Spark UI, YARN/application logs, CloudWatch, and S3 metrics?
7. How would skew, small files, excessive shuffle, Python UDFs, and poor join strategies affect cost?
8. How do bootstrap actions, custom images, dependency packaging, IAM roles, network access, and secrets differ across deployment options?
9. How would you establish a cost-per-terabyte and cost-per-successful-batch baseline?
10. What would you do if a job succeeds on a larger cluster but fails intermittently on a smaller one?

**Answer:** [Read the detailed answer](../answers/emr-answers.md#q-aws-emr-001)


---

<!-- Consolidated from 05-aws-cloud/questions/02-event-driven-data-ingestion-and-orchestration.md; original section content retained. -->
