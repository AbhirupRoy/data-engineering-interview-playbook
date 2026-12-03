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

Casting is a business/data-contract decision. A cast may fail or produce nulls for malformed values depending on the operation and runtime. With `spark.sql.ansi.enabled=false`, an invalid string-to-decimal cast returns NULL; with ANSI mode enabled, the cast can raise a runtime exception. Do not assume a plain cast is a tolerant parser. If the contract is to quarantine malformed amounts, use `try_cast` where supported by the deployed Spark runtime (for example, `F.expr("try_cast(amount AS DECIMAL(18, 2))")`), then route NULL parse results to quarantine and record metrics. Profile invalid values and do not silently coerce identifiers or financial decimals to floating point where precision matters; use an appropriate decimal type.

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

---

## Progressive follow-up answers

These answers follow the numbering in the [AWS Glue question](../questions/01-aws-glue-interview-questions.md).

<a id="q-aws-glue-001-follow-ups"></a>

### Q-AWS-GLUE-001 — Follow-up answers

1. **DynamicFrame versus DataFrame:** A DynamicFrame is Glue's record-oriented abstraction that can represent inconsistent or ambiguous field types and provides Glue transforms such as ResolveChoice. A Spark DataFrame has a defined schema and integrates directly with Spark SQL, Catalyst optimization, and the wider DataFrame API. Use DynamicFrames where Glue-specific schema-resolution features help; use DataFrames for typed relational transformations and broad Spark compatibility.
2. **ResolveChoice:** It resolves choice types caused by records with different types at the same path. Depending on the contract, cast to a common type, project a selected type, retain alternatives in a structured representation, or split/quarantine incompatible values. Relationalize is useful for converting nested structures into related tables, not a default step for every JSON input.
3. **Conversion considerations:** Conversion can force schema interpretation and expose ambiguous or malformed values; incompatible records may error or require explicit mapping. Glue-specific DynamicFrame metadata/transforms are not automatically preserved as DataFrame semantics. Define and test the schema and error policy before conversion.
4. **Stable output schema:** Declare an explicit StructType/target contract, normalize field names and types, validate required fields and nullability, and route unknown/incompatible fields to quarantine or a controlled schema-evolution process. Compare the actual output schema with the published contract before writing/catalog registration.
5. **Bookmarks versus idempotency:** Job bookmarks track source processing progress for supported sources/transforms. They do not make the sink transactional, prevent duplicate target writes, or guarantee exactly-once business effects. Use deterministic batch/file identity and an idempotent target publication/merge protocol.
6. **Least privilege:** Scope the job role to required S3 prefixes/actions, Glue catalog databases/tables, connection resources, and KMS keys. Separate read and write prefixes; restrict temporary/script/log locations; avoid wildcard access and broad pass-role permissions. Use resource policies and VPC/network controls where appropriate.
7. **Encryption boundaries:** At-rest encryption protects stored S3 objects, logs, and supported metadata using service-managed or customer-managed KMS keys. In-transit encryption protects network connections with TLS. Client-side encryption encrypts before data reaches the service and shifts key/format management to the application. KMS key policies/grants must authorize the Glue job role and relevant service principals for required operations; IAM permission alone may not be sufficient if the key policy does not allow use.
8. **Sensitive leakage:** Avoid secrets, tokens, PII, full source records, and connection strings in job arguments, Spark logs, exception messages, metrics dimensions, and debug dumps. Redact structured logs, restrict log-group access/retention, and use secret references rather than plaintext arguments.
9. **Testing:** Include mixed/choice types, missing/extra fields, malformed records, decimal/timestamp precision, duplicate batches, empty input, partial writes, retry after commit, bookmark reset/replay, and schema changes. Test publication markers/target idempotency and run integration tests with the actual Glue version, IAM, KMS, catalog, and connection configuration.
10. **Performance evidence:** Inspect Glue/Spark version, worker type/count, startup time, input bytes/files, partition sizes, task duration distribution, shuffle read/write, skew, spill, GC, executor loss, and S3 request patterns. Reduce columns/rows early, compact small files, use native expressions, tune shuffle partitions based on measured task sizes, and benchmark worker changes against cost per successful batch.

