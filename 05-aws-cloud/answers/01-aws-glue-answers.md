# AWS Glue — Detailed Interview Answers

<a id="q-aws-glue-001"></a>
## Q-AWS-GLUE-001 — Choose Between Glue DynamicFrames and Spark DataFrames; Secure the Job

[Back to question](../questions/01-aws-glue-interview-questions.md#q-aws-glue-001)

### DynamicFrame versus DataFrame

A Glue DynamicFrame is a Glue abstraction designed for semi-structured data and records whose fields may have inconsistent types. It represents type ambiguity explicitly (for example, a choice type) and offers Glue-specific transforms and integration with Glue features.

A Spark DataFrame is Spark SQL's distributed, schema-based abstraction. It is usually preferable for relational transformations, joins, window functions, SQL expressions, and operations that benefit from Catalyst optimization and the broader Spark ecosystem.

Neither is universally faster or more correct. Choose based on source characteristics and required transformations. A common pattern is to read irregular source data into a DynamicFrame, inspect/resolve ambiguous fields, convert to a DataFrame with an explicit schema, perform relational transformations, and convert back only when a Glue-specific sink/API requires it.

### Resolve schema ambiguity deliberately

Illustrative Glue PySpark pattern (exact APIs and supported choice actions depend on Glue runtime version):

```python
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

source_dyf = glue_context.create_dynamic_frame.from_catalog(
    database="landing",
    table_name="events",
    transformation_ctx="source_events",
)

# Inspect schema and choice types before selecting a resolution policy.
source_dyf.printSchema()

# Resolve ambiguous source representations to strings first. Parse the
# financial value into a fixed-precision decimal in the DataFrame layer.
resolved_dyf = source_dyf.resolveChoice(
    specs=[("event_id", "cast:string"), ("amount", "cast:string")],
    transformation_ctx="resolve_source_types",
)

events_df = resolved_dyf.toDF().withColumn(
    "amount",
    F.col("amount").cast(DecimalType(18, 2)),
)
```

Casting is a business/data-contract decision. A cast may fail or produce nulls for malformed values depending on the operation and runtime. In the example, invalid amount strings become NULL when cast to `DecimalType(18, 2)`; detect and quarantine those rows before publication, and record metrics. Profile invalid values and do not silently coerce identifiers or financial decimals to floating point where precision matters; use an appropriate decimal type.

DataFrame transformations should declare/select expected columns and types, validate required fields and uniqueness, and explicitly handle additive or breaking schema changes. Schema inference is not a durable contract.

### Bookmarks, retries, and sink correctness

Glue job bookmarks track source processing progress for supported sources and transformations. They do not make arbitrary output writes transactional and do not guarantee end-to-end exactly-once delivery. A retry after partial output can still duplicate or leave incomplete data unless the sink protocol is idempotent or transactional.

Use stable batch/run identity, deterministic output locations or transactional table commits, validation before publication, and a recovery strategy for partially written output. Test reruns and failures between write and commit.

### Security model

Apply least privilege to the Glue job role: restrict S3 prefixes, catalog resources, KMS keys, secrets, and network resources to what the job needs. Separate roles and environments where appropriate. Avoid broad wildcard permissions as a shortcut.

- **At rest:** use S3 server-side encryption (for example SSE-KMS) for source, destination, temporary, and staging locations; ensure the role and key policy/grants permit the required operations. Consider encryption for catalog metadata and other persisted service resources according to the service's supported controls.
- **In transit:** use TLS for service/API and JDBC connections; validate certificates and avoid downgrading to plaintext endpoints.
- **Credentials:** retrieve secrets through an approved secret-management mechanism and grant access only to the required secret. Do not hardcode credentials in scripts, job arguments, connection properties, or logs.
- **Logs and observability:** restrict CloudWatch log access and retention; redact secrets and sensitive payload fields before logging. Job arguments and exception text can also expose secrets.
- **Network:** place connections in appropriate VPC subnets/security groups and constrain outbound access to required endpoints. Encryption does not replace network isolation or authorization.

Encryption is layered: enabling an S3 encryption setting does not automatically encrypt every external JDBC endpoint, log stream, or application-level payload. Verify each storage and transport boundary.

### Performance and operations

Inspect the Glue/Spark runtime version, worker type/count, input file sizes, partition counts, shuffle volume, skew, spill, executor/driver memory, and task-duration distribution. Reduce input columns early, use predicate pushdown where supported, avoid excessive small files, prefer native Spark expressions, and choose partitioning based on downstream access patterns. Increasing workers may improve parallelism but can increase cost or expose skew and small-file overhead.

### Tests and evaluation

Test mixed types, missing/extra fields, malformed records, decimal precision, null identifiers, duplicate keys, empty input, and schema evolution. Add integration tests for S3/KMS/catalog permissions and actual Glue runtime behavior; local unit tests cannot prove IAM or managed-service configuration.

- **Weak:** Says DynamicFrames are always faster or that bookmarks guarantee exactly once.
- **Competent:** Explains schema flexibility, conversion, and basic encryption.
- **Strong:** Defines a schema resolution/quarantine policy and distinguishes bookmarks from sink idempotency.
- **Exceptional:** Covers IAM/KMS/TLS boundaries, log leakage, partial-write recovery, runtime compatibility, and evidence-led cost/performance tuning.
