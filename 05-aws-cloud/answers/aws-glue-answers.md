# AWS Glue — Detailed Interview Answers

This file contains interviewer answers for all AWS Glue questions: fundamentals, senior production grilling, elimination-round scenarios, job types and runtime, worker sizing, CloudFormation, CI/CD, and the VPC/ENI lifecycle incident. Candidate-facing prompts are in [AWS Glue — Interview Questions](../questions/aws-glue-questions.md).

Original question IDs and answer anchors are retained.

---

<a id="q-aws-glue-001"></a>
## Q-AWS-GLUE-001 — Choose Between Glue DynamicFrames and Spark DataFrames; Secure the Job

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-001)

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

---

<a id="q-aws-glue-002"></a>
## Q-AWS-GLUE-002 — Design a Service-Agnostic PySpark Job That Can Move from Glue to EMR

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-002)

### 1. Start with the portability boundary

The objective is not to make every infrastructure concern provider-neutral. The objective is to keep **business transformations and data contracts independent of the execution service**.

A useful structure is:

```text
src/
  app/
    pipeline.py             # orchestration of read -> transform -> validate -> write
    transforms/
      normalize.py          # pure Spark DataFrame transformations
      enrich.py
      business_rules.py
    contracts/
      schemas.py             # explicit input/output schemas
      validation.py
    ports/
      source.py              # source interface / contract
      sink.py                # sink interface / contract
      state.py               # incremental progress interface
    adapters/
      glue/
        entrypoint.py        # Glue argument parsing and optional Glue APIs
        source.py            # Glue Catalog / DynamicFrame / bookmark adapter
      spark/
        entrypoint.py        # spark-submit entry point for EMR
        source.py            # Spark-native readers or catalog adapter
      sinks/
        s3_parquet.py
        jdbc.py
        snowflake.py
  tests/
    unit/
    integration/
    contract/
```

The exact directory names are not important. The dependency direction is: platform entry points call application services; application transformations do not import Glue, boto3, EMR APIs, or environment-specific paths.

A good separation is:

- **Core:** DataFrame-to-DataFrame transformations, explicit schemas, business validation, deterministic keys, and publication rules.
- **Platform adapter:** job argument parsing, Spark session/context creation where required, Glue Catalog/DynamicFrame integration, bookmark handling, runtime-specific connector setup, and platform logging/metrics.
- **Infrastructure/deployment:** IAM roles, networking, job definitions, EMR application/cluster configuration, S3 artifact locations, secrets and orchestration.
- **Configuration:** environment-specific values supplied externally; no hard-coded DEV/PROD paths, account IDs, role ARNs, passwords, or worker settings inside transformations.

Do not build an elaborate plugin framework for a two-job application. Introduce interfaces at boundaries that are genuinely expected to vary.

### 2. DataFrame versus DynamicFrame: the practical choice

A Spark DataFrame is the default choice for the reusable transformation layer. It is part of Apache Spark and is available on Glue Spark, EMR on EC2, and EMR Serverless when the application is compatible with the selected Spark runtime.

A Glue DynamicFrame is an AWS Glue abstraction. It is useful when the application needs Glue-specific capabilities such as:

- Representing inconsistent field types through Choice types before resolving them.
- Glue-specific transforms such as `ResolveChoice`, `Relationalize`, and Glue error handling.
- Glue Catalog / Glue connection integration through GlueContext APIs.
- Glue job bookmarks for supported DynamicFrame source operations.

A strong hybrid pattern is:

1. Read irregular source data with a DynamicFrame only when its schema/reader behavior is useful.
2. Inspect and deliberately resolve Choice types, malformed values and schema drift.
3. Convert once to a Spark DataFrame at the application boundary.
4. Perform joins, aggregations, windows, filtering, validation and business logic using Spark DataFrame APIs and native Spark SQL functions.
5. Convert back to DynamicFrame only if a Glue-specific writer/transform is actually required.

Do not convert back and forth repeatedly. Do not use DynamicFrame just because the job happens to run on Glue. If a native Spark reader plus explicit schema handles the input contract correctly, use it.

Conversion is not a magic portability layer: `DynamicFrame.toDF()` requires resolving Choice types through its conversion options where necessary, and `DynamicFrame.fromDF()` requires duplicate column names to have been resolved. The DynamicFrame's Glue-specific metadata and methods do not become portable DataFrame behavior.

### 3. Critical trap: Glue bookmarks are not portable Spark state

Glue job bookmarks are service-managed state. They are not a Spark feature and are not automatically available when the application runs on EMR. In Glue, bookmark-enabled source reads use Glue APIs such as DynamicFrame readers with a stable `transformation_ctx`, together with `job.init()` and `job.commit()`. AWS documentation specifically ties bookmark state to the job and transformation context.

A Spark DataFrame transformation can still be used after a bookmark-enabled DynamicFrame read. The important limitation is at the **source read/progress tracking boundary**: ordinary Spark DataFrame/Spark SQL source reads do not automatically acquire Glue bookmark semantics.

For portability, choose one of these approaches deliberately:

**Option A — External incremental state (usually best for cross-runtime portability)**

- Define a source contract: immutable file/batch manifest, monotonically increasing source sequence, CDC offset, or a reliable watermark plus tie-breaker.
- Store progress in a durable state store independent of the execution service.
- Read a bounded, reproducible input range for each batch.
- Persist the batch identity and source range before processing.
- Write to a staging/attempt location or transactional sink.
- Validate counts, keys, control totals and business rules.
- Publish/commit the output idempotently.
- Advance the external progress state only after successful publication.
- Make replay and concurrent-attempt fencing explicit.

**Option B — Platform-specific incremental adapters**

Keep Glue bookmarks in the Glue adapter and implement an equivalent source-progress adapter for EMR. This can be reasonable during a staged migration, but the two implementations must share the same source contract and be tested for equivalent boundaries. Do not assume bookmark state can simply be exported and imported into EMR.

**Option C — Reprocess and deduplicate**

For bounded, immutable inputs, deliberately re-read a known range and use deterministic batch IDs/keys plus idempotent writes. This can simplify correctness, but measure the extra scan and compute cost.

A watermark alone is not sufficient when records can arrive late, keys can tie, source rows can be updated/deleted, or timestamps can be corrected. Define inclusive/exclusive boundaries, tie-breakers, late-arrival policy, CDC ordering, delete semantics, and backfill behavior.

Neither bookmarks nor an external checkpoint makes the sink atomic. The publication protocol must independently prevent partial or duplicate business output.

### 4. Example: keep transformations pure

The following is illustrative application code. It uses only PySpark APIs and can be imported by Glue or EMR entry points, provided the selected runtime supports the used APIs.

```python
# app/transforms/normalize.py
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def normalize_events(source: DataFrame) -> DataFrame:
    return (
        source
        .select(
            F.col("event_id").cast("string").alias("event_id"),
            F.col("customer_id").cast("string").alias("customer_id"),
            F.to_timestamp("event_time").alias("event_ts"),
            F.col("amount").cast("decimal(18,2)").alias("amount"),
        )
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_ts").isNotNull()
            & F.col("amount").isNotNull()
        )
    )
```

This function does not know whether its input came from a Glue DynamicFrame, Spark reading Parquet, JDBC, or another supported source. In production, do not silently drop invalid rows as this small example does: return accepted and rejected datasets (or apply a documented quarantine policy), record reason codes, and reconcile counts.

An application service can orchestrate the stages without knowing which platform launched it:

```python
# app/pipeline.py
from app.transforms.normalize import normalize_events

def run_pipeline(spark, source_adapter, sink_adapter, config):
    raw_df = source_adapter.read(config.input_spec)
    curated_df = normalize_events(raw_df)

    source_adapter.validate_input(raw_df, config)
    sink_adapter.validate_output(curated_df, config)
    sink_adapter.publish(curated_df, config.output_spec)
```

The adapters implement the I/O and platform-specific behavior. Keep SparkSession creation in the entry point or runtime bootstrap; do not create a new SparkContext inside reusable transformation modules.

A minimal Glue entry point may create/use GlueContext, optionally read through a DynamicFrame for bookmark or schema-resolution needs, convert to DataFrame, and invoke the shared pipeline. An EMR entry point uses the SparkSession provided by `spark-submit` and an EMR-compatible source/state adapter. The shared transformation modules remain unchanged.

### 5. Avoid hidden Glue coupling

Search the entire application—not just the main script—for these dependencies:

| Glue-specific coupling | Portable design / migration action |
|---|---|
| `GlueContext`, `Job`, `awsglue.*` imports | Confine to Glue adapter and entry point |
| DynamicFrame transforms and Choice types | Resolve at ingestion boundary; pass DataFrames to core |
| `job.init()`, `job.commit()`, `transformation_ctx`, bookmarks | Replace with explicit state/progress contract or retain only in Glue adapter |
| `getResolvedOptions` | Parse config in a platform entry point; pass a validated config object to core |
| `from_catalog` / `from_options` | Put catalog and reader selection behind source adapter; verify EMR Catalog integration and permissions |
| Glue connections and connection properties | Externalize endpoint/config; use runtime-specific secrets, network and connector configuration |
| Glue-only optimized connectors or writers | Verify equivalent EMR connector and version; otherwise isolate and document a replacement |
| Glue temporary directories and job arguments | Use explicit application configuration and runtime-specific staging paths |
| Glue metrics/logging utilities | Emit application-level structured logs/metrics; add service-specific forwarding separately |
| Glue runtime-provided libraries | Declare, pin, package and test dependencies explicitly |

Using the AWS Glue Data Catalog from EMR is possible with the appropriate EMR/Hive metastore configuration and IAM access, but that still creates an AWS service dependency. It is decoupled from Glue execution, not cloud-provider-neutral. If the goal is portability beyond AWS, catalog, object storage, identity and table-format choices need a broader abstraction and compatibility plan.

### 6. Package once; configure each runtime

Build the application as a versioned Python package or wheel. Keep dependency declarations and lock strategy in source control. Publish immutable artifacts and record checksums, Python version, Spark compatibility range, connector versions and build metadata.

- **Glue:** use the supported Glue dependency mechanisms for that runtime, such as additional Python modules, Python files, or a supported virtual environment approach. Do not assume a local virtual environment can be copied unchanged.
- **EMR on EC2:** install or distribute the same compatible application artifact and dependencies through the cluster bootstrap/environment or Spark submission mechanism.
- **EMR Serverless:** provide the application artifact and dependencies using supported job submission mechanisms, such as S3-hosted Python files/archives and Spark submit configuration. Validate the exact EMR release's dependency and native-library requirements.

Do not rebuild different application code for each platform. Environment-specific packaging may differ, but promote the same application source/build artifact where runtime compatibility permits. Native wheels must match Python ABI, OS/glibc and CPU architecture. JARs must match the Spark, Scala and Java compatibility of the target runtime.

### 7. Spark compatibility is a release gate

Glue and EMR do not share one universal Spark runtime. GlueVersion selects a Glue-managed Spark/Python environment; an EMR release selects its own Spark, Python, Java and Hadoop stack. A move between them is a runtime migration, not just a job-submission change.

Before migration, create a matrix containing:

- Glue version and its Spark/Python/Java/Scala versions.
- Target EMR release and its Spark/Python/Java/Scala/Hadoop versions.
- Python package versions and native wheel tags.
- JVM connector/JAR versions, Scala binary version and transitive dependencies.
- Spark SQL behavior, ANSI mode, timezone, parser, serialization and relevant configuration.
- Data source/sink connector support and authentication mechanism.
- Table format/catalog integration (for example Iceberg) and supported runtime combinations.
- Architecture (x86_64 versus arm64), if native dependencies are used.

Test behavior and query plans on the target runtime. A job that imports successfully can still produce different results or performance because of Spark version changes, connector behavior, SQL settings, timestamp parsing, decimal handling, partitioning, adaptive query execution or dependency conflicts. Avoid depending on undocumented Glue-provided libraries or internal Spark implementation classes.

### 8. Configuration, security and operations

Pass a validated configuration object to the application. Keep input/output locations, catalog, database/table, batch range, business date, connection identifiers, partition strategy and quality thresholds outside transformation code. Separate secrets from ordinary configuration; retrieve them at runtime using the target platform's identity and secret integration.

For each execution service, separately configure:

- IAM/runtime identity and least-privilege access to S3, KMS, catalog, secrets and external systems.
- VPC/subnet/security-group/DNS/endpoint connectivity.
- Spark driver/executor resources, dynamic allocation and service-specific worker sizing.
- Logs, Spark event logs, metrics, tracing/correlation IDs and alert delivery.
- Retry policy, timeout, concurrency, cancellation and orchestration.
- Temporary/staging locations and cleanup policy.

Keep application-level structured logs and business metrics portable. Service dashboards and native metrics will differ; do not promise identical observability across Glue and EMR.

### 9. Testing strategy

Use multiple layers:

1. **Pure unit tests:** transformations with explicit schemas and small DataFrame fixtures; include nulls, malformed values, duplicate keys, timestamp boundaries, decimals and schema evolution.
2. **Contract tests:** input/output schema, partition columns, deterministic keys, quarantine reason codes, count reconciliation and idempotent publication.
3. **Local Spark integration tests:** validate real Spark behavior, joins, windows, serialization and file formats. Local mode does not prove managed-service IAM, network or runtime compatibility.
4. **Glue integration tests:** DynamicFrame conversion, bookmarks (if used), Glue Catalog, Glue connections, job arguments, KMS, VPC and actual Glue runtime.
5. **EMR integration tests:** target EMR release, job submission, dependency distribution, catalog/connector configuration, runtime role and network access.
6. **Cross-runtime equivalence tests:** run the same fixed immutable input and compare schema, row-level results (with deterministic ordering where appropriate), rejected records, aggregates and output contract.
7. **Failure/replay tests:** fail after staging write, before publication, after publication but before progress advancement, and during retries. Prove that recovery does not lose or double-publish data.

### 10. Migration acceptance plan

Do not switch production merely because the job starts on EMR.

- Inventory all Glue imports, DynamicFrame operations, bookmarks, Glue connections, optimized connectors, job arguments, temporary paths, libraries and catalog assumptions.
- Freeze a representative input snapshot or immutable batch manifest.
- Run the existing Glue implementation and the EMR candidate against equivalent input.
- Compare schemas, keys, null/reject counts, row counts, aggregates, business invariants and downstream results.
- Compare runtime, shuffle/spill, executor/driver pressure, startup overhead, throughput and total cost using the same workload and success criteria.
- Test late data, duplicate delivery, partial writes, retries, replay, concurrent runs and backfill.
- Run a controlled canary or shadow execution; do not let both runtimes independently publish the same batch without fencing.
- Define cutover ownership for incremental state. Do not run Glue and EMR concurrently against independent progress trackers and assume there will be no overlap or gap.
- Keep the old artifact and a documented rollback/forward-recovery plan. Rollback of compute configuration does not reverse already-published data or transfer bookmark state.

### Interviewer evaluation rubric

- **Weak:** Says DataFrames are portable and DynamicFrames are slow; removes imports without finding bookmarks, connectors, Glue Catalog assumptions or state behavior.
- **Competent:** Separates transformations from I/O and can explain DynamicFrame conversion and runtime compatibility.
- **Strong:** Designs adapters, explicit schemas/configuration, portable incremental state, reproducible packaging and cross-runtime tests.
- **Exceptional:** Identifies hidden service coupling, defines a safe state cutover, handles connector/runtime differences, proves output equivalence, and measures cost/performance without duplicate publication.

**Critical elimination signal:** A candidate who claims the job is portable because all transformations use DataFrames, but cannot explain how Glue bookmarks, Glue Catalog access, connector libraries, IAM, dependency ABI, and incremental state will work on EMR, has not designed a portable application.

---

<a id="q-aws-glue-002-follow-ups"></a>

### Q-AWS-GLUE-002 — Follow-up answers

1. **Core versus adapter:** Keep DataFrame transformations, business rules, explicit schemas, validation and deterministic keys in the core. Keep GlueContext, DynamicFrame readers/writers, job bookmarks, getResolvedOptions and Glue-specific integrations in the Glue adapter. Keep Spark-submit configuration, EMR runtime setup and EMR-specific dependency delivery in the EMR adapter.
2. **DataFrame versus DynamicFrame:** Prefer DataFrames for the shared processing layer. Use DynamicFrames where Choice types, Glue transforms, Glue Catalog integration or bookmark-enabled reads are required. A hybrid ingestion boundary is often appropriate; avoid repeated conversions.
3. **Bookmarks on EMR:** Glue bookmarks and transformation_ctx state are Glue-managed and do not transfer automatically. Use a portable external progress store/source offset/manifest and an idempotent sink protocol, or implement and validate separate platform adapters against the same source contract. Never assume a DataFrame read inherits Glue bookmark behavior.
4. **Catalog, paths and connectors:** Isolate catalog/table lookup and source/sink creation behind adapters. EMR can use the Glue Data Catalog with correct configuration and permissions, but this remains an AWS dependency. Verify each connector's EMR availability/version and authentication. Keep paths and connection identifiers in configuration, not transformation functions.
5. **Packaging:** Build a versioned Python package/wheel and immutable release. Deliver it through each service's supported mechanism. Pin dependencies and record checksums/runtime compatibility. Native wheels and JARs must match the target Python ABI, OS/architecture, Spark, Scala and Java versions.
6. **Runtime checks:** Compare Glue and EMR Spark/Python/Java/Scala/Hadoop versions, SQL behavior, connector versions, table-format support, native libraries, architecture, timezone/ANSI/parser settings and relevant Spark configuration. Test on the exact target release.
7. **Testing:** Unit-test pure transformations; contract-test schemas and publication; use local Spark for fast integration; then test Glue-specific features on Glue and EMR-specific submission, IAM, networking, dependencies and catalog access on EMR. Run cross-runtime equivalence and failure/replay tests.
8. **Operations:** Keep business logs/metrics portable but configure service-native logs, resource sizing, IAM, VPC, orchestration, retries and alerts per runtime. Driver/executor sizing and submission parameters are not necessarily interchangeable between Glue and EMR.
9. **Hidden coupling:** Search imports and runtime assumptions, not only DataFrame calls. Glue bookmarks, GlueContext readers/writers, DynamicFrame transforms, Glue connections, getResolvedOptions, Glue-provided libraries, job arguments, temporary directories and optimized connectors may all bind the application to Glue.
10. **Acceptance:** Compare fixed inputs, schemas, row-level outputs, rejects, aggregates, correctness, performance and cost. Test retries, partial publication, late data, backfill and state cutover. Fence concurrent runs and preserve a rollback/forward-recovery path.

### Important precision points for interviewers

- A DynamicFrame is not a separate distributed execution engine; it is a Glue data abstraction integrated with Spark.
- DataFrames improve reuse across Spark distributions, but do not make AWS dependencies disappear.
- Glue job bookmarks are not a general Spark checkpoint API and do not provide end-to-end exactly-once sink semantics.
- The Glue Data Catalog can be used by EMR, but using it still couples metadata management to AWS.
- Glue and EMR runtime versions are independently selected. Validate exact versions and connectors rather than assuming source compatibility guarantees runtime compatibility.
- A portable transformation package does not imply portable IAM, networking, orchestration, monitoring or deployment.

### Official references

- [DynamicFrame class and conversion APIs](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)
- [AWS Glue type systems and Choice types](https://docs.aws.amazon.com/glue/latest/dg/glue-types.html)
- [Glue job bookmarks and transformation context](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [Glue bookmark tracking and supported sources](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Migrate Apache Spark programs to AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/glue-author-migrate-apache-spark.html)
- [EMR Serverless Spark job configuration](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-spark.html)
- [What is Amazon EMR Serverless?](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/emr-serverless.html)

---

The VPC resource-lifecycle incident has its own maintained question and answer pair:
[Q-AWS-GLUE-003 — Candidate question](../questions/aws-glue-questions.md#q-aws-glue-003) · [Detailed answer](05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md#q-aws-glue-003).


---

<!-- Consolidated from 05-aws-cloud/answers/01-s3-object-storage-and-safe-publication-answers.md; original answer content retained. -->

# S3, Object Storage, and Safe Publication — Detailed Answers



---

<a id="q-aws-glue-sr-001"></a>
## Q-AWS-GLUE-SR-001 — Reconstruct a Production Pipeline You Personally Owned

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-001)

### What a strong answer establishes

A senior engineer narrates a concrete pipeline at operational depth, not a service catalogue. Expect a coherent path such as source/landing contract → trigger/orchestrator → Glue job → validation → isolated output → publication/commit marker → catalog/consumer hand-off. The exact architecture may differ; the candidate must explain why.

A credible answer includes:
- **Workload shape:** bytes, records, object count and size distribution, partition cardinality, arrival pattern, late-data behavior, peak concurrency, freshness objective and downstream read pattern.
- **Runtime identity:** GlueVersion, Spark/Python compatibility, job type, worker type/count or capacity model, dependencies and deployment artifact.
- **Ownership boundary:** code and decisions personally owned, what platform/security teams supplied, and interfaces with source/consumer teams.
- **Operational evidence:** run IDs, metrics/logs, Spark UI/stage evidence, alarms, reconciliation, incident timeline and cost reports.
- **Correctness boundary:** when a batch becomes visible/committed, how consumers avoid partial output, and how failed runs replay.
- **Trade-offs:** what was deliberately not done, alternatives considered, and what changed after an incident.

Figures need not be exact from memory. A credible candidate distinguishes telemetry from estimates and knows where the source of truth lives. Do not reward false precision.

### Follow-up answers and probes

1. **Run path:** Draw the real flow, including source arrival, orchestration, job execution, temporary/staging output, validation, final publication, catalog update and consumer notification. Identify the commit boundary. Writing Parquet files is not automatically publishing a complete dataset. Strong answers use a manifest/commit marker, transactional table format, versioned batch prefix or another explicit protocol, and explain consumer behavior.
2. **Workload figures:** Ask for representative and peak runs: input bytes/object count, average/p95 file size, rows, partitions, shuffle volume, output files, worker allocation, duration, retries and failure rate. Ask which dashboard/log/run ID proves each figure. If a value is not remembered, ask how they would retrieve it; bluffing is worse than an honest estimate.
3. **Runtime compatibility:** GlueVersion determines the managed Spark/Python runtime for Spark jobs. The candidate should describe dependency compatibility, wheel/native-library constraints, behavior changes, deprecation, integration tests and staged rollout. Check the target Glue version's supported runtime matrix; “latest is always better” is not a migration plan.
4. **Service boundaries:** DynamicFrames, Glue job/bookmark APIs, Glue Data Catalog, Glue connections and Glue Data Quality are Glue-specific; DataFrame execution, joins, shuffles and Catalyst are Spark concepts; S3 behavior, IAM/KMS, VPC networking and Snowflake load semantics have their own guarantees. Confusing these boundaries is a warning.
5. **Personal ownership:** Ask for a code/module, design decision, incident, pull request, dashboard, test, deployment or review artifact they could explain. Do not require confidential artifacts or customer data. Ask what they personally changed and what the team did.
6. **Incident and recovery:** Expect detection, scope, containment, recovery, reconciliation and prevention. A strong answer states bad/good data boundaries, replay method, duplicate/missing-data checks, downstream communication and a permanent regression test.

### Red flags

- Cannot name source format, target contract, Glue runtime or orchestration path of their flagship pipeline.
- Gives only architecture buzzwords, team size, percentages or throughput claims without workload shape or telemetry.
- Treats successful Glue job status as proof the business dataset is correct and published.
- Cannot distinguish personal contribution from team/platform ownership.
- Describes no real failure, rollback, reconciliation or trade-off.

**Scoring (0–4):** 0 = no coherent real example; 1 = service-level description only; 2 = plausible architecture but weak evidence/ownership; 3 = coherent implementation with measurable workload and recovery; 4 = precise ownership, evidence, correctness boundary, incident learning and trade-off reasoning.

---

<a id="q-aws-glue-sr-002"></a>
## Q-AWS-GLUE-SR-002 — Prove Incremental Correctness, Bookmark Semantics and Replay Safety

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-002)

### Correctness model

Glue job bookmarks persist processing state for supported sources/transforms. They are not a distributed transaction spanning source, Spark transformations, S3 output, catalog update, Snowflake and orchestration notification. A bookmark does not make arbitrary sink writes exactly-once. The candidate must describe independent state machines and recovery.

A strong design normally has:
1. Stable source identity (object key plus version/ETag or producer batch ID, as appropriate), not merely a filename that may be overwritten.
2. Deterministic run/batch identity and isolated staging prefix.
3. Idempotent writes or a transactional target protocol (for example, a table format with atomic commits, or controlled Snowflake staging/merge).
4. Validation and reconciliation before publication.
5. Explicit publication record/manifest/commit marker and consumer contract.
6. Replay that can rerun a known source range without silently skipping or double-applying data.

For append-only immutable S3 objects, bookmarks help avoid repeatedly processing previously seen inputs. Glue bookmarks use object last-modified times for supported S3 sources. Changing a source path while retaining the same transformation context can reuse stale state. A source contract permitting overwritten keys makes correctness harder; versioned/immutable objects and explicit manifests are safer.

### Follow-up answers and probes

1. **Bookmark lifecycle:** A script calls `job.init` to load state and `job.commit` to persist updated state. `transformation_ctx` identifies stateful source/transform elements. Explain where the bookmark advances relative to sink and publication. Do not claim it atomically commits arbitrary output files. See [bookmark overview](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html) and [bookmark programming guide](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html).
2. **Changing path/context:** Reusing a context after changing the source can apply old bookmark state to the new source and skip data. A safe migration uses a deliberate new context/job identity or controlled bookmark reset, backfill into an isolated target, validation and cutover. Resetting state alone does not clean or deduplicate the sink.
3. **S3 semantics:** Bookmarks use object last-modified times for supported S3 sources. Replacing an object can make it eligible again; late objects may be discovered on a later run; timestamp-based discovery is not a producer-side immutable batch contract. Ask about versioning, immutable keys, manifests, event notifications, listing scale and late-arrival windows. An S3 event is a trigger, not proof that a complete multi-file batch arrived.
4. **Output commit protocol:** Write each attempt to isolated staging or a transactional table; validate schema, row counts/control totals and quality constraints; then publish a manifest/commit marker or commit the table transaction. Consumers read only committed batches. Avoid overwriting a shared prefix while consumers list it.
5. **Failure windows:** If output is written but bookmark/notification fails, replay must detect the same batch and either verify/reuse committed output or safely rewrite its isolated attempt. If bookmark advances before output is safely committed, replay may skip source data; recovery may require bookmark rewind/reset plus deterministic sink deduplication or backfill. Strong answers discuss both orderings.
6. **JDBC/CDC differences:** JDBC bookmarks require suitable bookmark keys and source ordering assumptions; a monotonically increasing key is not a substitute for update/delete CDC. For CDC, preserve source transaction/order metadata, operation type, key, event version/LSN and tombstones; deduplicate deterministically and make merge/delete application idempotent. State source connector limitations and isolation model rather than claiming updates are captured automatically.

### Red flags

- “Bookmarks guarantee exactly once.”
- Assumes bookmark state rolls back when S3/Snowflake writes fail.
- Cannot explain `job.init`, `job.commit` or stable transformation contexts.
- Recommends resetting bookmarks without sink cleanup/replay.
- Treats S3 notifications as a complete-batch transaction.
- Ignores overwritten keys, late files, CDC updates/deletes or partial publication.

**Scoring (0–4):** 0 = equates bookmarks with exactly-once; 1 = knows enable/disable only; 2 = understands source tracking but not failure windows; 3 = designs idempotent sink and replay; 4 = reasons through both bookmark/sink commit orderings, late/overwritten inputs and downstream publication.

---

<a id="q-aws-glue-sr-003"></a>
## Q-AWS-GLUE-SR-003 — Diagnose a Slow and Expensive Glue Job Without Guessing

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-003)

### Investigation sequence

Do not accept “increase DPUs,” “use G.2X,” “enable auto scaling,” “cache it,” or “salt the key” as diagnoses. Ask for evidence from the slow stage and compare like-for-like runs.

1. Establish a baseline for identical input scope, output contract, freshness, concurrency and success criteria.
2. Separate Glue startup/provisioning, source listing/scan, transformation, shuffle, write/commit and downstream wait time.
3. Inspect Spark stages/tasks: input bytes/records, task-duration distribution, shuffle read/write, spill, GC, executor loss, skew, failed/retried tasks and output file sizes.
4. Identify the bottleneck before choosing a change.
5. Change one major variable at a time and test representative, peak and skewed data.
6. Compare cost per successful unit of work and operational risk, not just one run's billed amount.

### What an excellent candidate should do before naming an optimization

The candidate should establish a causal chain, not recite a tuning checklist:

**Symptom → measurement → operator/stage → data or resource cause → controlled change → correctness/performance verification.**

For example, “high spill” is not yet a root cause. Ask whether it is concentrated in one stage, whether the stage is a join/aggregation, whether one or a few tasks dominate, whether partition sizes are imbalanced, and whether executor memory/GC pressure is secondary to skew or oversized partitions.

A useful diagnosis table for the interviewer:

| Evidence pattern | Plausible interpretation | Next proof |
|---|---|---|
| Long driver time before tasks start; very high S3 object count | Listing, file discovery, metadata or planning overhead | Separate Glue startup from source listing and scan; inspect object count/size distribution and partition metadata |
| Most tasks finish quickly; a few have extreme duration and shuffle bytes | Skew or uneven partition sizes | Compare max/p95/median task metrics and inspect key-frequency distribution |
| Broadly high shuffle read/write and spill across many tasks | Expensive wide dependency, large join/aggregation, or poor partition sizing | Inspect executed physical plan, exchange operators, shuffle volume and partition sizes |
| High GC and executor loss across many tasks | Memory pressure, oversized partitions, cache/broadcast pressure, or Python/native overhead | Correlate GC time, peak execution/storage memory, container metrics, executor logs and task input size |
| Low executor utilization with long wall-clock time | Insufficient parallelism, scheduling/resource wait, serial bottleneck, or driver-side work | Inspect task count/duration, executor slots, scheduler delay, job startup and stage dependencies |
| Large number of tiny output files | Excessive output partitions or high-cardinality directory partitioning | Inspect files per partition, file-size distribution and downstream planning/listing cost |
| Runtime improves but retries, missed SLA or data defects increase | Optimization invalidated the business success criteria | Compare successful complete batches, quality controls, retries and end-to-end freshness |

Do not imply one metric maps uniquely to one cause. Require the candidate to triangulate Spark UI, Glue/CloudWatch metrics, event logs, job-run details, input layout and the physical plan.

### A defensible cost calculation

A useful normalized measure is:

`cost_per_successful_TB = total_relevant_compute_cost / successfully_published_input_TB`

For a fixed batch, the denominator may instead be successfully published records or batches. State exactly what is included: Glue DPU/worker consumption, retries and failed attempts, FLEX or other execution class effects, orchestration, storage/request costs where material, and downstream reprocessing caused by the job. Compare equivalent input scope, data distribution, output contract, freshness and concurrency. Do not compare a quiet low-volume week with a peak-volume week and call the difference an optimization.

A 30% claim is only credible when the candidate can show the measurement source, comparison windows, workload normalization, successful output counts, and the change that caused the reduction. A shorter single run or lower worker count is not enough.

### Controlled experiment standard

A strong candidate changes one material variable at a time unless testing an explicitly designed bundle. They preserve a representative baseline, include peak and skewed data, run enough repetitions to understand variance, compare p50/p95 duration and cost per successful unit, and verify output equivalence. They also define a rollback threshold—for example, unacceptable p95 runtime, cost regression, increased failure rate, or any correctness/SLA breach.

### Follow-up answers and probes

1. **Cost baseline:** Compare total cost for the same completed business workload (for example, cost per successful batch or per TB/records), not merely cost per run if input volumes changed. Include retries, failed runs, orchestration, storage/request effects and downstream reprocessing where material. Hold freshness, completeness, quality, concurrency and output format constant. A 30% claim needs dates, usage evidence, workload normalization and the change.
2. **Evidence by bottleneck:** High source-listing/driver time suggests too many objects or metadata enumeration; long-tail task durations suggest skew/uneven partitions; high shuffle and spill suggest join/aggregation pressure; high GC or executor loss suggests memory pressure; low worker utilization may indicate insufficient parallelism or waiting; tiny output files indicate write/commit overhead. Use Glue observability, CloudWatch and Spark UI/event logs together. A single utilization average can hide stragglers.
3. **Join strategies:** Broadcast only when the filtered build side is safely small and fits executor memory; otherwise it can cause OOM. AQE can coalesce shuffle partitions, handle some skew and convert join strategies when enabled/supported, but inspect the executed plan. Repartitioning may improve parallelism but causes shuffle. Salting distributes a known hot key but adds replication/complexity. Pre-aggregation is valid only when semantics are preserved and data is reduced before the expensive join.
4. **Capacity and scheduling:** Worker type affects per-worker resource shape; worker count/max workers affects available capacity and parallelism. Auto Scaling can add/remove workers based on demand for supported Glue versions/job types, but does not repair skew or poor partitioning. FLEX is for workloads tolerant of variable start/completion timing; it is not a Spark optimization. Validate regional/runtime support and compare actual consumption/cost. As of 9 December 2026, Glue 6.1 runs Spark 4.1.3/Python 3.14 and defaults new Spark jobs without an explicit worker type to Graviton/arm64; an explicitly configured x86 worker type remains x86. Verify native Python wheels/JNI libraries and connector compatibility with the selected architecture. Glue 6.1 also enables its balanced managed scaling profile by default for Spark batch jobs, so inspect the actual scaling profile and observed executor allocation rather than assuming older auto-scaling behavior. See [Glue auto scaling](https://docs.aws.amazon.com/glue/latest/dg/auto-scaling.html), [job properties and queuing](https://docs.aws.amazon.com/glue/latest/dg/add-job.html), and the [Glue 6.1 migration guide](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html).
5. **File and scan design:** Use partition pruning/pushdown where supported, select required columns, avoid high-cardinality partition layouts, compact excessive small files, and choose output partitioning for consumer filters. Coalesce may reduce parallelism; repartition adds a shuffle. Avoid a single giant output file. S3 listing and catalog partition metadata can dominate jobs with huge object counts.
6. **Verify the percentage:** State baseline/post-change periods, comparable workload, cost source, successful output count, retries and SLA. Identify whether savings came from runtime, workers, retries, scans, execution class or reduced downstream work. Name trade-offs such as longer completion, less headroom, skew sensitivity or recovery time.

### Red flags

- Quotes a percentage without baseline, workload denominator, dates or cost source.
- Treats worker count as the only tuning lever.
- Uses cache, broadcast or salting without data-size and plan evidence.
- Confuses FLEX scheduling with auto scaling or execution optimization.
- Reports a faster job that drops data, changes quality or misses freshness.

**Scoring (0–4):** 0 = guesses; 1 = lists knobs; 2 = recognizes metrics but lacks diagnosis; 3 = evidence-led root cause and controlled benchmark; 4 = reproducible normalized cost claim with correctness/SLA guardrails and quantified trade-offs.

---

<a id="q-aws-glue-sr-004"></a>
## Q-AWS-GLUE-SR-004 — Handle Schema Drift, Data Quality and Catalog Contracts

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-004)

### Expected design

A crawler discovers or updates metadata; it does not decide whether a business schema change is compatible. A production pipeline needs an explicit schema contract and controlled evolution policy. DynamicFrames can represent choice types and Glue transforms can help resolve them, but the output contract should be deliberate and validated.

### Follow-up answers and probes

1. **Crawler versus explicit schema:** Crawlers are useful for discovery, exploration and controlled catalog population. Inferred metadata can vary with sample/content and should not silently redefine a consumer contract. Mature pipelines version schemas and apply reviewed catalog changes.
2. **Change categories:** Additive nullable fields may be backward-compatible if consumers tolerate them. Renaming/removing fields, changing semantic meaning, narrowing types or changing key behavior are breaking. Ambiguous values should be normalized under a documented policy or quarantined. Malformed values should not be silently coerced into plausible business values.
3. **Validation:** Parse money as fixed-precision decimal; define timestamp timezone/parsing policy; validate required fields/nullability, business-key uniqueness, referential integrity and allowed domains. Separate parse failure from legitimate NULL. Record rejected row counts/reasons and control totals. Avoid float for financial values.
4. **Glue Data Quality:** DQDL/Glue Data Quality can express reusable checks and profile catalog/ETL data. Use it for suitable declarative rules and monitoring; keep complex cross-record invariants, deterministic normalization and application-specific quarantine logic in tested code/SQL where clearer. Decide whether a failed rule blocks publication, routes records or alerts; a score without an action policy is not a control. See [AWS Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html).
5. **Compatibility and deployment:** Use schema versions, additive-first rollout, consumer compatibility tests, staged catalog updates and producer/consumer coordination. Deploy code and catalog changes in an order that avoids a job observing a partially updated contract. Support old/new versions during cutover when required.
6. **Proof and reconciliation:** Reconcile source count/amounts to accepted + quarantined + intentionally filtered counts; verify uniqueness and aggregate controls; write to staging; publish only after validation; compare curated output to Snowflake load/merge metrics and target counts. Keep batch/run IDs across layers.

### Red flags

- “Crawler handles schema evolution automatically.”
- Accepts every new field/type without impact analysis.
- Treats NULL after cast as proof malformed values were handled.
- Quotes a data-quality percentage without denominator, rule semantics or failure action.
- Cannot reconcile source, quarantine, curated and Snowflake counts.

**Scoring (0–4):** 0 = trusts inference; 1 = basic schema/crawler awareness; 2 = explicit schema but weak evolution/rejection policy; 3 = versioned contract, quarantine and reconciliation; 4 = safe producer/consumer rollout, measurable quality gates and tested failure behavior.

---

<a id="q-aws-glue-sr-005"></a>
## Q-AWS-GLUE-SR-005 — Secure a Glue-to-JDBC/Snowflake Pipeline in a VPC

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-005)

### Expected reasoning

Security and connectivity are separate dimensions. Diagnose the exact failing hop and principal. Do not solve a timeout with IAM or an AccessDenied with a security-group change.

### Follow-up answers and probes

1. **Identity:** The job assumes its configured IAM role; the principal launching/updating the job may need `iam:PassRole`. Glue operations may involve service-linked/service principals and resource policies. The job role needs only required S3, Glue Catalog, Secrets Manager, KMS, logging and network-related permissions. Explain which API call is made by which identity.
2. **Network:** Check subnet selection, route tables, DNS, security-group egress/ingress, NACLs, VPC endpoints, NAT where public service endpoints are required, JDBC listener and return path. Test DNS, TCP reachability and TLS handshake separately. A timeout is not invalid credentials or certificate rejection.
3. **KMS and services:** S3 SSE-KMS requires S3 access plus permission to use the key; key policy/grants and encryption context can constrain use. Secrets Manager retrieval requires secret permission and possibly decrypt permission for its key. CloudWatch log encryption/access is a separate boundary. S3 default encryption does not cover every service or JDBC connection.
4. **Credential hygiene:** Retrieve credentials at runtime from Secrets Manager or approved injection; rotate them; do not place secret values in job arguments, template parameters, source control, logs or exception text. Restrict logs and Spark UI/event logs, and redact sensitive fields before logging.
5. **Lake Formation:** When Lake Formation governs catalog resources, data access may require Lake Formation grants in addition to IAM permissions, and access may be mediated through registered locations/credentials. Diagnose the actual authorization path rather than assuming S3 IAM is the whole policy.
6. **Proof:** Require least-privilege policy tests, positive and negative access tests, DNS/TCP/TLS tests from the relevant path, secret rotation test, KMS encrypt/decrypt/read/write test, log redaction check and a representative Glue integration run. Capture role/session identity and request/error IDs without exposing secrets.

### Red flags

- Proposes AdministratorAccess or wildcard KMS/S3 permissions as the first fix.
- Cannot distinguish IAM denial, key-policy denial, network timeout, DNS, TLS and database authentication.
- Believes a Glue Connection alone grants network or database authorization.
- Passes passwords in plaintext job arguments or logs.
- Treats encryption-at-rest as a substitute for TLS or authorization.

**Scoring (0–4):** 0 = broad permissions as fix; 1 = names IAM/KMS but cannot trace access; 2 = diagnoses one layer; 3 = traces identity/network/encryption correctly; 4 = least-privilege design plus positive/negative integration and rotation tests.

---

<a id="q-aws-glue-sr-006"></a>
## Q-AWS-GLUE-SR-006 — Deploy, Operate and Roll Back Glue with CloudFormation

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-sr-006)

### Expected deployment model

CloudFormation defines repeatable infrastructure and job configuration. Promote immutable script/dependency artifacts or reference immutable versioned locations. Environment differences should be explicit parameters, not console edits. Bookmark state and published data are runtime state and should not be assumed to roll back with a stack update.

### Follow-up answers and probes

1. **Job properties:** A Glue job resource can declare command/script location, role, GlueVersion, worker/capacity configuration, execution class, concurrency, timeout, retries, default/non-overridable arguments, connections, security configuration and tags. Use the current CloudFormation resource schema as authority; AllocatedCapacity is no longer supported. Do not set MaxCapacity together with WorkerType/NumberOfWorkers. See [AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html).
2. **Immutable artifacts:** Build a versioned wheel/script bundle, record checksum/build ID, pin dependencies and promote the same artifact through environments. Test against target Glue runtime's Python/Spark version and supported wheel/native dependencies. Avoid mutable `latest` paths and unpinned runtime installs from public sources in production.
3. **Deployment order:** Create/update IAM and KMS permissions, network resources and connections; deploy compatible catalog/schema changes; publish job code/config; run controlled validation; then enable/update triggers/workflows. Use explicit dependencies/stack outputs and prevent production triggers firing during an incomplete release.
4. **Drift and shared resources:** Detect console edits and reconcile through IaC. Be careful with replacement-required names, shared IAM roles/connections/catalog databases, cross-stack references and secret values. Store secret references, not plaintext, in templates/parameters. Separate resource ownership and avoid destructive replacement of shared resources.
5. **Rollback:** Roll back code/config to a known immutable artifact, but separately decide whether bookmark state is compatible. Code rollback does not undo source progress or published output. Use replay/backfill, versioned output and idempotent target commit. Reset bookmarks only with documented source-range and sink reconciliation.
6. **Operations:** Bound concurrent runs, define timeout/retry policy by failure class, alert on failures/lag/quality/reconciliation, quarantine poison inputs and preserve run IDs/manifests. Retries should not amplify deterministic data errors or create concurrent conflicting writes. Use a lock/lease, batch ownership record or transactional commit protocol where overlapping runs could publish the same logical batch.

### Red flags

- Treats CloudFormation rollback as rollback of data, bookmark state or Snowflake writes.
- Uses mutable script paths or unpinned dependencies without an artifact strategy.
- Cannot explain GlueVersion/runtime compatibility or deployment order.
- Allows triggers to run during incomplete schema/code deployment.
- Retries every failure without idempotency or concurrency control.

**Scoring (0–4):** 0 = console-only/manual; 1 = basic template knowledge; 2 = deploys resources but weak artifact/state rollback model; 3 = repeatable versioned deployment and safe operational controls; 4 = environment promotion, drift control, bookmark/data rollback separation and concurrency-safe publication.

---

## How to select one strong engineer from twenty candidates

### Interview design: 90–110 minutes

| Time | Exercise | What it exposes |
|---|---|---|
| 15–20 min | Q-AWS-GLUE-SR-001: reconstruct personally owned pipeline | Real ownership, depth and ability to quantify |
| 15–20 min | Q-AWS-GLUE-SR-002: partial-write/bookmark failure | Correctness, replay and delivery semantics |
| 15–20 min | Q-AWS-GLUE-SR-003: investigate “30% cheaper” claim | Measurement, Spark diagnosis and trade-offs |
| 10–15 min | Q-AWS-GLUE-SR-004: schema drift/data quality | Contract thinking and data integrity |
| 10–15 min | Q-AWS-GLUE-SR-005: VPC/KMS/role failure | Practical security and troubleshooting |
| 10–15 min | Q-AWS-GLUE-SR-006: CloudFormation release/rollback | Production delivery and operational ownership |

For a shorter loop, do the first three in depth and choose one of the last three based on claimed experience. Keep core prompts and scoring anchors consistent across candidates.

### Evidence rules that make rehearsed answers harder to pass

1. **Ask for a concrete run, not a project summary.** Pin down one source, one job, one target, one incident and one change personally made.
2. **Change one condition mid-answer.** Example: “The job wrote 70% of files and failed before notification,” or “the source overwrote the same S3 key.” Ask what changes. This tests reasoning, not memorized wording.
3. **Ask for observable proof.** Which Spark stage, CloudWatch metric, Glue run field, S3 manifest, CloudTrail event, reconciliation query or Snowflake load result would confirm the claim?
4. **Ask for the failed alternative.** What did they try that did not work? Why? What evidence made them abandon it?
5. **Separate personal contribution from team achievement.** Ask what code, test, template, design, review or incident decision they personally owned.
6. **Do not demand confidential evidence.** Accept a redacted diagram, reconstructed metric, pseudo-code, or explanation of where evidence would be found. Score technical specificity and consistency, not access to a former employer's systems.
7. **Do not reward jargon density.** A candidate saying “AQE, salting, bookmarks, Lake Formation, FLEX” must explain when the mechanism applies and its failure mode.
8. **Use a short live exercise.** Give a small Glue/PySpark snippet or job configuration with one or two defects and ask the candidate to reason through it. Avoid obscure syntax trivia; assess debugging and tests.

### Scorecard

Score each dimension 0–4. Record specific evidence for every score; do not score confidence, accent, charisma or years alone.

| Dimension | Weight | Evidence |
|---|---:|---|
| Production ownership and architecture | 20% | Concrete run, boundaries, personal decisions, incident |
| Correctness, bookmarks and replay | 20% | Failure windows, idempotency, publication and reconciliation |
| Spark/Glue performance and cost | 20% | Stage-level diagnosis, normalized cost claim, trade-offs |
| Data contracts and quality | 10% | Schema evolution, quarantine, quality gates, control totals |
| Security and connectivity | 10% | Identity/network/KMS tracing and least privilege |
| IaC, release and operations | 10% | Immutable artifacts, deployment/rollback, concurrency |
| Testing and engineering judgment | 10% | Failure injection, integration tests, clear assumptions |

**Weighted score:** `sum((dimension_score / 4) × dimension_weight)`.

Suggested interpretation:
- **Below 50:** reject for this senior role; major gaps in fundamentals or evidence.
- **50–64:** not yet senior-ready for independent Glue ownership.
- **65–74:** capable engineer, but needs support in one or more critical areas.
- **75–84:** strong senior candidate if no critical dimension is weak.
- **85–100:** exceptional evidence across design, implementation, failure recovery and trade-offs.

**Recommended minimum bar:** overall 75/100, with at least 3/4 in production ownership, correctness/replay and performance/cost. A candidate who cannot explain bookmark limitations or safe partial-write recovery should not pass a role requiring independent production Glue ownership, regardless of total score.

### Critical failure signals

Treat these as strong negative evidence when the candidate persists after a neutral probe:
- Claims Glue bookmarks provide end-to-end exactly-once processing.
- Cannot describe how consumers avoid reading partial multi-file output.
- Cannot explain a real performance claim with a comparable baseline and measurement source.
- Recommends broad AdministratorAccess as the normal permissions fix.
- Cannot distinguish Spark execution behavior from Glue service behavior.
- Cannot identify their personal contribution to the claimed project.
- Has no testing/reconciliation strategy for replay, schema changes or recovery.

One isolated terminology mistake is not an automatic rejection. Ask a clarifying follow-up and assess whether the candidate reasons, corrects themselves and validates assumptions. The concern is confident persistence in a false model.

### Avoid false positives and false negatives

No interview can guarantee a candidate cannot bluff. The best defense is triangulation: the same claim should remain consistent across architecture, implementation detail, failure handling, telemetry and a small live exercise. Give candidates time to think, allow honest estimates, and distinguish unfamiliar service details from weak engineering fundamentals. A strong engineer may not remember an exact API parameter but should know how to verify it and reason safely.

Do not hire solely on a high score if evidence is fabricated or internally contradictory. Do not reject solely because a candidate has not used one Glue feature if they demonstrate strong transferable Spark, data correctness, AWS security and operational reasoning.

---

## Official references for interviewer verification

Check the deployed Glue version and Region before treating a feature or worker type as universally available.

- [AWS Glue job bookmarks — overview and limitations](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Using job bookmarks in Glue scripts](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [AWS Glue auto scaling](https://docs.aws.amazon.com/glue/latest/dg/auto-scaling.html)
- [Configuring Glue Spark job properties](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [AWS::Glue::Job CloudFormation resource](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [AWS Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html)


---

<!-- Consolidated from 05-aws-cloud/answers/03-aws-data-lake-catalog-and-query-engineering-answers.md; original answer content retained. -->

# AWS Data Lake Catalog and Query Engineering — Detailed Answers



---

<a id="q-aws-pipe-002"></a>

## Q-AWS-PIPE-002 — “I Built Workflow Orchestration Using Step Functions and Lambda”

[Back to candidate question](../questions/aws-glue-questions.md#q-aws-pipe-002)

## 1. What the résumé statement could mean

The statement is plausible but underspecified. It can describe very different levels of engineering:

| Implementation level | What the candidate may actually have built | Interview interpretation |
|---|---|---|
| Basic trigger | Lambda receives an event and calls Glue `StartJobRun`. | Job launcher, not necessarily workflow orchestration. |
| Basic dependency chain | Lambda starts job A, waits/polls, then starts job B. | Custom orchestration; ask about polling, timeout, duplicate starts and recovery. |
| Step Functions orchestration | State machine sequences jobs, branches on results, retries transient errors and handles failure notifications. | Genuine orchestration if the candidate understands execution semantics and failure paths. |
| Production workflow platform | Reusable state-machine patterns, parameterized jobs, idempotent batch identity, concurrency controls, durable publication, observability, replay and least-privilege roles. | Strong senior-level ownership if demonstrated with a real incident and operational evidence. |

The candidate must distinguish **starting a job**, **knowing that it completed**, **knowing that its data committed correctly**, and **making that data visible to downstream consumers**. These are four different things.

## 2. A defensible reference architecture

A common batch design:

1. **Trigger:** EventBridge, EventBridge Scheduler, an S3 event routed through EventBridge/SQS, an API or an upstream workflow starts a Step Functions execution. The input identifies the logical batch, source version/date, dataset and immutable configuration/artifact version.
2. **Validate input:** A short Lambda checks required parameters, manifest availability, allowed dataset and configuration. It should not scan or transform a large dataset.
3. **Prepare run context:** A Lambda or a direct service integration resolves metadata and returns a compact object: `batchId`, `dataset`, `sourceUri`, `sourceVersion`, `target`, `attemptId` and configuration version.
4. **Run ETL:** Step Functions invokes Glue or EMR. Where the integration supports it, use the optimized Run a Job pattern (`.sync`) so the workflow waits for job completion rather than treating job submission as job success.
5. **Validate output:** A separate validation step checks expected partitions/files, schema, row counts, control totals, duplicate keys and business rules. For large data, run validation in Glue/EMR or query the target; do not move data through Lambda.
6. **Publish/commit:** The job writes to an isolated attempt path or transactional table. Only after validation does a controlled commit publish a manifest, update a catalog/table snapshot or atomically advance a small pointer/metadata record.
7. **Notify and record:** Emit a completion event and persist workflow/job/commit identifiers for audit and downstream correlation.
8. **Failure path:** Classify the error, retry only safe transient failures, quarantine permanent data errors, alert with run context and leave incomplete attempts unpublished.

Step Functions owns **control flow**. Lambda performs short control-plane functions. Glue/EMR owns distributed data processing. S3/table-format commit logic owns dataset visibility.

## 3. Step Functions versus Lambda: what belongs where?

| Responsibility | Preferred component | Reason |
|---|---|---|
| State transitions and dependency ordering | Step Functions | Durable workflow state, branching, retries, parallel execution, wait and failure paths. |
| Lightweight input validation / metadata lookup | Lambda | Short bounded compute and service/API glue. |
| Large scans, joins, shuffles and distributed transformation | Glue / EMR | Distributed processing engines; not Lambda workloads. |
| Job submission and completion coordination | Step Functions optimized service integration where supported | Avoids custom polling and makes the job lifecycle visible in workflow history. |
| Complex custom API interaction not supported directly | Lambda or AWS SDK integration | Use only when the integration adds real value. |
| Durable business idempotency / commit state | Transactional database, catalog/table format or conditional object/metadata write | Workflow history alone is not the data commit protocol. |

Do not put a long-running ETL process inside Lambda merely because Lambda can invoke the next service. Lambda has its own execution, memory, payload and concurrency constraints. The Spark job belongs in Glue/EMR.

## 4. Direct Glue integration versus Lambda-start-and-poll

### Preferred simple pattern: Step Functions waits for Glue

The optimized Glue integration supports the Run a Job pattern:

```json
{
  "RunGlueJob": {
    "Type": "Task",
    "Resource": "arn:aws:states:::glue:startJobRun.sync",
    "Parameters": {
      "JobName": "customer-curation",
      "Arguments": {
        "--batch_id.$": "$.batchId",
        "--source_uri.$": "$.sourceUri",
        "--attempt_id.$": "$.Execution.Id"
      }
    },
    "Next": "ValidateOutput"
  }
}
```

This is an illustrative Amazon States Language fragment. The surrounding state machine, IAM policies, argument encoding, error handling and job configuration must be supplied and tested. The `.sync` pattern is supported for Glue in Standard Workflows; Express Workflows support request-response integrations only, not Run a Job or callback patterns.

### Alternative: Lambda starts the job and Step Functions polls

This can be justified if Lambda performs nontrivial custom submission logic, resolves a dynamic target, calls an unsupported API, or implements a deliberate integration boundary. In that design:

- Lambda calls `StartJobRun` and returns the `JobRunId` immediately.
- Step Functions stores that ID.
- A Wait state delays the next status check.
- A Task calls `GetJobRun`.
- A Choice state branches on terminal/nonterminal status.
- A timeout and failure path bound the polling loop.

Avoid putting a `while` loop with sleep/polling inside Lambda. It consumes Lambda duration and hides orchestration state. Also avoid a very short Step Functions polling interval: it increases Lambda/API calls and can hit service throttles without making the ETL job finish sooner.

**Critical follow-up:** If Lambda calls `StartJobRun` but times out before returning the JobRunId, Step Functions may not know whether Glue accepted the request. Retrying the Lambda can start a second job. The design needs a durable idempotency/claim record or a deterministic run-submission protocol; a Lambda timeout does not prove that the downstream API call did not happen.

## 5. Dependency management: what does “job B depends on job A” mean?

A dependency should be represented by an explicit success condition, not simply by a delay or by the existence of a file.

Good options:

- Sequential state transition: the state machine enters B only after A's task reports successful completion.
- Parallel state / Map: independent tasks run concurrently; the workflow joins only after the required branches complete.
- Data readiness contract: A publishes a committed manifest or table snapshot only after its output is complete; B consumes that committed version.
- External dependency: a Choice/Wait loop checks a durable upstream status or receives a callback/event, with timeout and stale-status protection.

A weak design says “wait five minutes and start the next job.” Elapsed time is not proof of completion.

A status row should include at least logical batch identity, dataset, state, attempt, start/end time, source version, job run ID and commit identifier. A stale `SUCCESS` for yesterday's batch must never satisfy today's dependency.

## 6. Retry, Catch and failure classification

Retries should be based on error semantics:

| Failure class | Example | Expected handling |
|---|---|---|
| Transient infrastructure/API | Throttling, temporary service error, transient network issue | Bounded retry with backoff and jitter where supported. |
| Capacity/concurrency | Job concurrency quota reached | Retry with controlled delay or queue admission; do not create a retry storm. |
| Data-quality / contract | Invalid schema, malformed mandatory field, failed reconciliation | Fail or quarantine; do not retry unchanged input indefinitely. |
| Configuration / permission | Missing IAM permission, invalid parameter, missing secret | Fail fast, alert and fix configuration. |
| Ambiguous completion | Job may have written output but caller timed out | Reconcile job/commit state before starting a new logical attempt. |

A senior candidate should explain:

- Which error names are retried and why.
- Maximum attempts and backoff strategy.
- Task timeout and overall workflow timeout.
- What the Catch path records and alerts.
- Whether a retry can repeat a side effect.
- How operators resume or redrive after fixing the root cause.

Do not retry every error with `States.ALL`. A permanent schema error will not become valid after five attempts.

**Important semantics:** Standard Workflows provide durable execution and an exactly-once workflow execution model for states unless Retry is configured. That does not make external side effects magically exactly once. A retried Task, duplicate trigger, ambiguous API response or data sink still requires idempotency. Express Workflows have different execution semantics: asynchronous Express is at-least-once and synchronous Express is at-most-once.

## 7. Idempotency and duplicate execution

Define a logical work identity separately from an attempt identity.

Example:

```text
logical_batch_id = dataset + source_business_date + source_version
attempt_id       = unique execution/attempt identifier
```

A robust workflow should:

1. Derive the same logical batch ID for duplicate triggers representing the same business input.
2. Acquire a conditional claim/lease in a durable store (for example, a DynamoDB item with a conditional write) so two executions cannot both become the publisher for the same logical batch.
3. Record the Step Functions execution ARN, Glue JobRunId, source identity and attempt.
4. Write each attempt to a distinct staging prefix, such as `staging/dataset/batch_id/attempt_id/`.
5. Make the final publication conditional and idempotent.
6. Treat a duplicate trigger as “already running”, “already committed” or “safe to resume”, not as permission to append the same data again.
7. Expire/release leases safely and reconcile abandoned claims after worker or workflow failure.

Execution names can help with duplicate Standard Workflow starts, but they are not a replacement for a business-level idempotency ledger. Express workflows do not provide the same execution-start idempotency behaviour.

## 8. Partial writes and commit protocol

A Glue job can successfully write some objects and then fail. S3 object writes are not a multi-object transaction. A prefix containing files is not automatically a committed dataset.

A defensible approach:

- Use an immutable attempt-specific output path.
- Write all output files there.
- Validate schema, expected partitions, record counts, control totals and business invariants.
- Publish a manifest or commit a transactional table snapshot only after validation.
- Make consumers read committed manifests/table snapshots, never discover in-progress output by listing a shared prefix.
- Retain failed attempt data for diagnosis or clean it later with a lifecycle/garbage-collection process.
- Ensure retries do not append a second copy or expose files from two attempts.

For Iceberg/Delta/Hudi or another transactional table, explain the actual catalog/commit semantics and isolation level used. Do not claim that writing Parquet files to S3 alone gives atomic dataset publication.

## 9. Parallelism, Map and downstream protection

Use Parallel when a small fixed set of independent branches should run together. Use Map when the workflow must process a collection of items. Distributed Map can run child workflows for large-scale fan-out, but it is not a license for unbounded concurrency.

A senior design should set a concurrency ceiling based on the narrowest downstream dependency:

- Source database connection limit.
- API rate limit.
- Glue concurrent job quota / account capacity.
- Subnet IP capacity for VPC-connected jobs.
- Target database write capacity.
- S3 request and small-file pressure.

If ten datasets can run concurrently but the source database tolerates only three extracts, cap the relevant Map concurrency at three or use a separate admission-control mechanism. A workflow that starts 100 Glue jobs at once can overload the source even if AWS accepts all job submissions.

## 10. Standard versus Express

| Dimension | Standard | Express |
|---|---|---|
| Maximum execution duration | Up to 1 year | Up to 5 minutes |
| Execution semantics | Exactly-once workflow execution unless Retry is configured | Asynchronous: at-least-once; synchronous: at-most-once |
| Run a Job `.sync` | Supported for supported integrations, including Glue | Not supported |
| Callback `.waitForTaskToken` | Supported for supported integrations | Not supported |
| Execution history | Durable Step Functions history; retained for 90 days after completion | Use CloudWatch Logs for execution history/inspection |
| Pricing model | State transitions | Number of executions, duration and memory |
| Typical fit | Long-running ETL, auditable batch orchestration | Short, high-volume event processing |

A 45-minute Glue workflow should generally use Standard if Step Functions must wait for the Glue job using `.sync`. Express has a five-minute maximum and does not support the Run a Job integration pattern.

## 11. State payload and data transfer

Step Functions state/task input and output has a 256 KiB limit. Do not put dataframes, file contents, large manifests or thousands of object records into state payloads.

Pass references and compact metadata:

```json
{
  "batchId": "customer-2026-12-09-v17",
  "dataset": "customer",
  "sourceUri": "s3://landing/customer/batch=2026-12-09/manifest.json",
  "sourceVersion": "v17",
  "attemptId": "attempt-unique-id",
  "configVersion": "release-2026-12-09.3"
}
```

For large item collections, keep the collection in S3 and use a supported Map/Distributed Map input mechanism rather than expanding the entire collection into workflow state.

## 12. IAM role boundaries

There are distinct identities:

- **Trigger principal:** permission to start the state machine.
- **Step Functions execution role:** permission to invoke Lambda, start/wait for Glue or EMR, write logs, and pass the job execution role where required.
- **Lambda execution role:** only the permissions needed by that function (for example, read a configuration item or call a narrow API).
- **Glue job role:** permission for the ETL process to read source data, write target data, access catalog/KMS/secrets and use required network resources.

Permission to call `glue:StartJobRun` is not the same as permission for the Glue job to read an S3 bucket or decrypt a KMS key. The workflow role may also require `iam:PassRole` scoped to the specific Glue job role. Do not give the Step Functions role broad data-plane access merely because it starts the job.

## 13. Observability and recovery evidence

Propagate these identifiers end-to-end:

- Source event ID / object version / CDC sequence.
- Logical batch ID and dataset.
- Step Functions execution ARN.
- Lambda request ID.
- Glue JobRunId / EMR job or step ID.
- Attempt ID and immutable output prefix.
- Validation result and manifest/table snapshot ID.

Useful signals include workflow execution failures/timeouts, time spent in each state, Lambda errors/throttles/duration/concurrency, Glue job state and duration, job queue/startup time, source lag, output validation failures, stale claims, DLQ depth and end-to-end data freshness.

For “rerun only the failed dataset”, the workflow needs per-dataset status and commit identity. A rerun should use the same logical batch identity but a new attempt ID, skip already committed datasets after validating their commit record, and execute only the failed/uncommitted unit. Do not simply restart the entire state machine with a different name and hope it skips completed work.

## 14. Strong answers to the interview follow-ups

1. **Trigger/workflow type:** Name the real trigger, explain duplicate delivery and why Standard/Express was chosen. A multi-stage Glue batch workflow lasting longer than five minutes points to Standard.
2. **State machine:** Draw actual states and branches. Explain sequential dependencies versus independent parallel stages and the concurrency cap.
3. **Lambda role:** Keep Lambda short and bounded. If it only starts a Glue job and polls, challenge why optimized `.sync` was not used.
4. **Dependency proof:** A downstream state starts after the upstream job reports terminal success and, separately, its data commit/validation contract is satisfied.
5. **Payload:** Pass IDs and S3 references, not data. Know the 256 KiB state/task payload limit.
6. **Retry:** Distinguish transient infrastructure errors from permanent data/configuration errors. Explain retry backoff, timeout, Catch and idempotency.
7. **Ambiguous job start:** A Lambda timeout after the API call may leave a running Glue job. Persist a submission/idempotency record and reconcile before launching another job.
8. **Duplicate trigger:** Use a business batch ID, conditional claim/lease and idempotent commit. A workflow execution name alone is not sufficient.
9. **Partial output:** Use attempt paths and a manifest/table commit; readers must not discover incomplete prefixes.
10. **Fan-out:** Bound Map concurrency according to source and target capacity. Explain what happens when one branch fails.
11. **Standard/Express:** Know duration, execution semantics and integration-pattern differences; do not call both “exactly once”.
12. **Recovery:** Persist per-dataset status, attempt and commit references; rerun only uncommitted work.
13. **IAM:** Separate trigger, Step Functions, Lambda and Glue roles; understand `iam:PassRole`.
14. **Observability:** Trace source event → execution ARN → job run → output commit, not just CloudWatch log messages.
15. **Testing:** Demonstrate fault injection around side effects and ambiguous completion, not only happy-path unit tests.

## 15. Interviewer scoring rubric

| Score | Evidence |
|---:|---|
| 0 — No evidence | Repeats service definitions; cannot explain a real workflow or identify what Lambda/Step Functions actually did. |
| 1 — Basic implementer | Has invoked Lambda and started Glue jobs, but cannot explain dependency state, failure semantics, retries or duplicate execution. |
| 2 — Competent | Can draw a working state machine, explain sequential/parallel dependencies, use retries/Catch, pass parameters and describe basic monitoring. |
| 3 — Strong senior | Understands `.sync`, Standard versus Express, payload limits, idempotency, job-run tracking, partial publication, bounded concurrency, IAM role separation and replay. |
| 4 — Exceptional | Explains an actual ambiguous-completion incident, durable claim/commit protocol, per-dataset recovery, retry classification, operational metrics, cost/quotas, failure injection and the trade-offs behind the architecture. |

### Red flags

- “Step Functions guarantees the ETL data is exactly once.”
- “Lambda waits until Glue finishes” without explaining timeout, polling or the integration pattern.
- “The next job starts after five minutes.”
- “If the Glue job fails, we retry it” without discussing files already written.
- “The S3 prefix exists, so the data is ready.”
- “We use the execution ID as the only idempotency key” without defining business batch identity and duplicate-trigger behaviour.
- “We use Express for a 45-minute Glue job.”
- “We pass the entire dataset/manifest through Step Functions.”
- Cannot explain which IAM role is used by Step Functions, Lambda and Glue.
- Cannot identify a real production failure, job run ID, execution history or recovery action.

### What to ask when the candidate claims personal ownership

Ask them to sketch one actual state machine and provide sanitized examples of:
- One execution input and output.
- One Glue JobRunId and how it was tracked.
- One retry/Catch branch.
- One duplicate or failed execution and its outcome.
- The data commit/manifest path.
- The IAM roles involved.
- One CloudWatch metric or alarm they used.

A candidate who genuinely built and operated this should be able to explain the system's behaviour under failure, not merely draw a happy-path diagram.

## References (AWS documentation)

- [Step Functions optimized service integrations and integration patterns](https://docs.aws.amazon.com/step-functions/latest/dg/integrate-optimized.html)
- [AWS Glue integration with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [Choosing Standard or Express workflow type](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)
- [Step Functions service quotas — payload, duration and history limits](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)
- [Step Functions state machine concepts and service integration patterns](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-statemachines.html)
- [Lambda asynchronous invocation retries and duplicate delivery](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-error-handling.html)
- [Lambda retry behaviour by invocation type](https://docs.aws.amazon.com/lambda/latest/dg/invocation-retries.html)



---

<!-- Consolidated from 05-aws-cloud/answers/05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md; original answer content retained. -->

# AWS Glue Production Incident — Detailed Interviewer Answer



---

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting

[Back to question](../questions/aws-glue-questions.md#q-aws-glue-003)

### 1. Start by challenging the incident explanation

The team's explanation combines two distinct resource lifecycles:

1. **Glue job definition lifecycle:** CloudFormation creates, updates/replaces, and deletes the Glue job definition. The identity performing CloudFormation operations is the stack caller or configured CloudFormation service role. That identity needs the relevant Glue control-plane permissions and `iam:PassRole` for the job execution role.
2. **Glue run and ENI lifecycle:** A Glue job using a VPC connection creates ENIs in the configured subnet. The Glue job execution role needs the EC2 permissions required by Glue's VPC setup and cleanup, including `ec2:CreateNetworkInterface`, `ec2:DescribeNetworkInterfaces`, and `ec2:DeleteNetworkInterface` (plus other documented describe permissions as applicable).

**A generated Glue job name does not, by itself, prevent EC2 ENI deletion.** EC2 authorizes `ec2:DeleteNetworkInterface` against the ENI and applicable IAM conditions/resource context; it is not authorized against the Glue job ARN. A generated name can, however, break a separate deployment policy that scopes `glue:DeleteJob` to a fixed Glue job ARN. That can cause CloudFormation job-resource deletion to fail. It does not prove why a completed run's ENI remains.

The incident may therefore contain two independent defects:
- Deployment identity cannot delete a Glue job definition because the physical job name does not match its resource ARN policy.
- Glue execution role cannot delete a job-created ENI because the EC2 delete permission is missing or denied.

Do not conflate these. Confirm the actual denied API action and principal using CloudTrail.

### 2. Identity and permission boundary

| Actor / role | Responsibility | Typical relevant permissions |
|---|---|---|
| CloudFormation deployment identity or configured stack service role | Create/update/delete stack resources, including Glue job definition and IAM resources | CloudFormation permissions, `glue:CreateJob`, `glue:UpdateJob`, `glue:DeleteJob`, relevant `iam:PassRole`, and IAM permissions if it manages roles |
| Glue job execution role | Runtime access used by the job; includes Glue VPC ENI lifecycle permissions | `ec2:CreateNetworkInterface`, `ec2:DescribeNetworkInterfaces`, `ec2:DeleteNetworkInterface`, data/catalog/KMS/secrets permissions actually needed |
| Glue service principal | Assumes the execution role and orchestrates the managed Glue job | The execution role trust policy must allow `glue.amazonaws.com` to assume it |

The job execution role is not normally the role CloudFormation uses to call `glue:DeleteJob`. Likewise, granting `glue:DeleteJob` to the job execution role does not fix a missing EC2 ENI delete permission.

### 3. Corrected CloudFormation example

This example makes the job name stable and includes the ENI lifecycle permissions in the Glue execution role. The template is a focused teaching reference, not a complete production stack. Add the actual S3 script/data/temp paths, KMS, Secrets Manager, catalog, logging, and connection requirements. Validate with `cfn-lint` and deploy in a non-production account before production use.

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: Glue VPC job with stable name and ENI lifecycle permissions

Parameters:
  Environment:
    Type: String
    AllowedPattern: '^[a-z0-9-]+$'
  ApplicationName:
    Type: String
    AllowedPattern: '^[a-z0-9-]+$'
  GlueConnectionName:
    Type: String
  ScriptLocation:
    Type: String

Resources:
  GlueExecutionRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub ${Environment}-${ApplicationName}-glue-execution
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: glue.amazonaws.com
            Action: sts:AssumeRole
      Policies:
        - PolicyName: GlueVpcEniLifecycle
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Sid: GlueVpcNetworkInterfaceLifecycle
                Effect: Allow
                Action:
                  - ec2:CreateNetworkInterface
                  - ec2:DeleteNetworkInterface
                  - ec2:DescribeNetworkInterfaces
                  - ec2:DescribeSubnets
                  - ec2:DescribeSecurityGroups
                  - ec2:DescribeVpcAttribute
                  - ec2:DescribeVpcEndpoints
                  - ec2:DescribeRouteTables
                Resource: '*'
              - Sid: ReadJobScript
                Effect: Allow
                Action:
                  - s3:GetObject
                Resource: !Sub arn:${AWS::Partition}:s3:::example-artifacts-${AWS::AccountId}/glue/*

  GlueJob:
    Type: AWS::Glue::Job
    Properties:
      # Stable physical name makes job ARN scoping and operations predictable.
      Name: !Sub ${Environment}-${ApplicationName}-orders-etl
      Role: !GetAtt GlueExecutionRole.Arn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 2
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: glueetl
        ScriptLocation: !Ref ScriptLocation
        PythonVersion: '3'
      Connections:
        Connections:
          - !Ref GlueConnectionName
      Tags:
        Application: !Ref ApplicationName
        Environment: !Ref Environment
        ManagedBy: CloudFormation

Outputs:
  GlueJobName:
    Value: !Ref GlueJob
  GlueExecutionRoleArn:
    Value: !GetAtt GlueExecutionRole.Arn
```


**Runtime note (current as of 9 December 2026):** The example uses Glue 6.1, which runs Spark 4.1.3 and Python 3.14 on Java 17. The template explicitly selects `G.1X` (x86); Glue 6.1 new Spark jobs that omit `WorkerType` default to Graviton/arm64. If using `.GRAVITON` workers, rebuild and test native wheels/JNI libraries for arm64. Confirm regional availability and the target account's supported configuration before deployment. This example is still a teaching template and has not been deployed or validated in a live account.

The role is referenced by the job, so CloudFormation infers the dependency and creates the role before the job. Because the ENI policy is inline in the role, it is present as part of that role resource. If permissions are supplied by a separate `AWS::IAM::Policy` resource, add an explicit dependency from the Glue job to that policy to ensure it is attached before job use.

The example uses `Resource: "*"` for the EC2 network-interface actions because that is how AWS's documented Glue VPC permission examples commonly express these permissions. Do not assume that a narrower resource ARN or tag condition is valid for every action; check the current EC2 service authorization reference and test the exact policy. The S3 example is illustrative and must be replaced with actual least-privilege paths and required bucket-level actions.

An explicit Glue job `Name` improves predictable IAM scoping and operations. It is not a fix for missing `ec2:DeleteNetworkInterface`. Also note that changing the CloudFormation `Name` property requires replacement; plan name changes as controlled migrations.

### 4. Correct deployment-role policy

The deployment identity needs Glue job-definition permissions and permission to pass the execution role. Example statements to incorporate into the CloudFormation deployment role (not a complete CloudFormation execution policy):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ManageExpectedGlueJob",
      "Effect": "Allow",
      "Action": [
        "glue:CreateJob",
        "glue:GetJob",
        "glue:UpdateJob",
        "glue:DeleteJob"
      ],
      "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/ENV-APP-orders-etl"
    },
    {
      "Sid": "PassOnlyGlueExecutionRole",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::ACCOUNT_ID:role/ENV-APP-glue-execution",
      "Condition": {
        "StringEquals": {
          "iam:PassedToService": "glue.amazonaws.com"
        }
      }
    }
  ]
}
```

Replace the placeholders with the actual partition, region, account, and names. The deployment role also needs the CloudFormation and supporting IAM permissions required by the stack.

If generated job names are intentionally retained, the deployment policy must authorize the actual generated-name pattern. A bounded prefix wildcard can be appropriate in some deployment designs, but it grants management authority over every matching job. Prefer stable names where possible; otherwise constrain the prefix, deployment role, account/region, stack ownership and review process. Do not grant unrestricted `glue:*` as a shortcut.

### 5. Prove the root cause

Collect evidence before changing policy:

1. **CloudTrail EC2 events:** Search for `DeleteNetworkInterface` around the Glue run end time. Record the principal/assumed-role session, ENI ID, timestamp, error code and error message. An access-denied/`UnauthorizedOperation` event identifies an authorization path to investigate. Also inspect `CreateNetworkInterface` and `DescribeNetworkInterfaces`.
2. **CloudTrail Glue events:** Inspect `CreateJob`, `UpdateJob`, `GetJob` and `DeleteJob`. Determine which identity called them and whether the resource ARN/name matches the deployment role's policy.
3. **CloudFormation stack events:** Identify the exact logical resource that failed and its status/reason. A `DELETE_FAILED` on the Glue job definition is not the same thing as a failed EC2 ENI deletion.
4. **Glue job runs:** Correlate job name, run ID, start/end time, retries, terminal state and concurrent runs. Ensure the run is no longer active or terminating.
5. **EC2 ENIs:** Inspect ENI ID, description, status, attachment, subnet, security groups, requester-managed/owner information and tags. Correlate each ENI with a run where possible.
6. **Effective IAM controls:** Inspect the execution role's attached/inline policies, permissions boundary, session policy, SCP and applicable endpoint policies. Separately inspect the CloudFormation deployment identity's Glue resource scope and `iam:PassRole`.
7. **Time series:** Compare job end times, successful/denied delete events, ENI disappearance and subnet available-IP counts.

A missing permission often produces a denied API event. Normal cleanup latency may instead show a later successful deletion and eventual ENI disappearance. AWS notes that ENI release timing can vary; a job reaching a terminal state or a stack deletion completing is not proof that every private IP has already become reusable.

### 6. Safe recovery and prevention

- Pause or throttle new deployments/runs if subnet free addresses are critically low.
- Identify active and terminating Glue runs; allow supported service cleanup to complete.
- Fix the execution role's missing/denied ENI permissions and, independently, fix deployment-role Glue resource scoping if `DeleteJob` is denied.
- Reconcile failed CloudFormation resources using stack events and Glue APIs. Do not assume an orphaned job definition or ENI has the same owner/lifecycle.
- Do not indiscriminately delete requester-managed ENIs manually. First prove the owning run/service is inactive and follow AWS-supported cleanup guidance.
- Serialize stack operations or use deployment locks when many ephemeral stacks share a small subnet or stable physical job name.
- Drain active runs before replacing/deleting execution roles. Keep a shared role outside ephemeral stacks if its lifecycle should outlive individual jobs; otherwise model dependencies and teardown explicitly.
- Use bounded polling on Glue run state, ENI inventory and subnet free-IP count rather than a fixed sleep as proof of cleanup.
- Add alarms for subnet available IPs, ENI count, Glue concurrent runs, failed job starts and cleanup latency.
- Maintain subnet IP headroom and review concurrency/connection design. More subnets can add capacity but do not repair missing IAM permissions.

### 7. Follow-up answers

1. **Lifecycle actors:** CloudFormation's deployment identity manages the job definition and IAM resources. Glue assumes the job execution role for runtime operations, including required ENI permissions. Keep these identities distinct.
2. **Does generated Name block ENI deletion?** No, not directly. It can break a fixed-ARN `glue:DeleteJob` policy; EC2 ENI deletion is a separate authorization operation.
3. **Which role needs which permission?** Deployment identity: Glue control-plane operations and `iam:PassRole`. Execution role: runtime data access and Glue VPC ENI permissions. Trust policy: allow `glue.amazonaws.com`.
4. **Missing DeleteJob:** CloudFormation may fail to delete the job definition and the stack can enter a failed deletion state. This alone does not prove ENIs from completed runs remain.
5. **Missing DeleteNetworkInterface:** Glue may fail to release the ENI after the run. Look for denied EC2 API events and correlate the ENI ID.
6. **Delay versus denial:** Delay has eventual successful deletion; authorization failure has a denied event or persistent resource without successful deletion. Correlate principal and timestamps.
7. **Rapid replacement:** Old runs may still be terminating while new runs allocate ENIs. Stack resource deletion is not a synchronous guarantee of run cleanup.
8. **Naming:** Stable names simplify resource-level policies and operations. A bounded wildcard can support generated names but expands authority and must be constrained.
9. **Manual cleanup:** Never delete an ENI just because it looks old. Verify ownership, attachment and active-run status; follow service-supported cleanup procedures.
10. **Guardrails:** CloudTrail correlation, stack-event inspection, run-state polling, ENI inventory, subnet IP alarms, deployment locks and a documented cleanup runbook.

### Interviewer scoring rubric

- **Weak:** Blames the generated name as the direct cause of EC2 ENI deletion failure; says stack deletion instantly frees IPs; proposes manually deleting all ENIs.
- **Competent:** Knows Glue creates ENIs and identifies the need for `ec2:DeleteNetworkInterface`.
- **Strong:** Separates deployment identity from execution role, distinguishes `glue:DeleteJob` from ENI deletion, and requests CloudTrail evidence.
- **Exceptional:** Challenges the premise, understands asynchronous cleanup and CloudFormation dependency ordering, designs stable naming/least-privilege policies, and proposes safe recovery and subnet/deployment guardrails.

**Critical elimination signal:** The candidate cannot distinguish the Glue job-definition lifecycle from the EC2 ENI lifecycle, or cannot name which IAM principal and API action they would verify.

### Official references

- [AWS Glue — Set up network access to data stores](https://docs.aws.amazon.com/glue/latest/dg/start-connecting.html)
- [AWS Glue — Configure a VPC for your ETL job](https://docs.aws.amazon.com/glue/latest/dg/getting-started-vpc-config.html)
- [AWS re:Post — Resolve subnet free-address errors](https://repost.aws/knowledge-center/glue-specified-subnet-free-addresses)
- [AWS Glue — Configure job properties and job-run queuing limitations](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [AWS Glue 6.1 migration guide — runtime and Graviton changes](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html)
- [AWS Glue — Create an IAM policy for the AWS Glue service](https://docs.aws.amazon.com/glue/latest/dg/create-service-policy.html)
- [AWS managed policy — AWSGlueServiceRole](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSGlueServiceRole.html)
- [CloudFormation — AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [AWS Glue — Specifying resource ARNs](https://docs.aws.amazon.com/glue/latest/dg/glue-specifying-resource-arns.html)

### 8. What the AWS re:Post guidance adds — capacity is not only an IAM problem

The AWS re:Post article is important because it identifies several independent causes of the same startup symptom:

- The job's worker/DPU configuration may require more addresses than are currently available.
- Other workloads may consume addresses in the same subnet.
- Previous job-created network interfaces may not yet have been released.
- Network-interface cleanup is asynchronous in practical operation: AWS states that the Glue execution role calls `DeleteNetworkInterface` after a job completes, but release timing varies by system conditions. Rapidly submitting jobs can therefore produce temporary address pressure even when cleanup permissions are correct.
- AWS recommends comparing CloudTrail `DeleteNetworkInterface` event timestamps with Glue job end times to estimate the release delay in the environment.
- AWS Glue job queuing can help when resources are unavailable at job launch, but it has an important VPC-IP limitation: current Glue job-properties guidance says queuing is activated for an IP shortage detected at launch; if the shortage occurs after the driver starts while executors are being provisioned, the job fails rather than being queued. Queuing mitigates only some transient launch-time contention; it does **not** increase subnet capacity or fix cleanup/permissions problems.

The candidate should also know that DPU count is not a one-to-one substitute for network-interface count. Capacity must be reasoned about using the actual Glue worker type, number of workers, Glue version, concurrency, and other consumers of the subnet. Do not accept a simplistic statement such as 40 DPUs means 40 IPs without asking for the worker model and Glue version.

### 9. Strong investigation sequence expected from a senior candidate

1. **Establish the exact failure:** Capture the complete Glue error and startup phase from job-run details and CloudWatch logs. Distinguish an explicit `InsufficientFreeAddressesInSubnet` error from an ENI quota error, IAM denial, connection timeout, or Spark executor startup failure. Similar-looking symptoms can have different causes.
2. **Identify the connection's network placement:** Find the Glue connection attached to the job, its VPC/subnet/security groups, and the subnet's available IPv4 address count at the time of failure.
3. **Quantify demand:** For every affected job, calculate approximate concurrent worker-side address demand using its Glue version, worker type, number of workers, and maximum concurrent runs. Include other jobs/services using the same subnet and preserve headroom. Do not confuse DPU capacity with IP address count.
4. **Inventory network interfaces:** Filter ENIs by subnet and inspect status, description, requester-managed attributes, attachment, tags, and creation time. Correlate candidates with Glue job runs. Do not delete resources solely because they look old.
5. **Prove cleanup behaviour:** In CloudTrail, filter EC2 management events for `DeleteNetworkInterface`; inspect the event principal, event time, ENI ID, error code and message. Compare successful/denied deletion times with Glue run end times. A denied event points to an authorization/control-policy issue; a later successful deletion points to cleanup latency; no matching event requires further investigation rather than an assumption.
6. **Separate job control-plane permissions:** Inspect CloudFormation stack events and CloudTrail Glue `CreateJob`, `UpdateJob`, and `DeleteJob` events. Determine whether the deployment identity's resource ARN scope matches the actual physical job name.
7. **Evaluate all effective policy layers:** Inspect the Glue execution role's policies, permissions boundary, session policy, SCP and any applicable endpoint policy. Separately inspect the CloudFormation service/deployment role and `iam:PassRole`.
8. **Mitigate based on evidence:** Reduce concurrency/worker demand if necessary, enable job queuing for transient bursts, expand or select a suitably sized subnet if capacity is structurally inadequate, and repair the exact denied permission if cleanup is blocked. These mitigations address different causes and may need to be combined.

### 10. Additional operational mitigations from AWS guidance

- **Job queuing:** Enable Glue job queuing where supported and appropriate, with a finite queue timeout. It smooths temporary contention but is not a substitute for sufficient address capacity.
- **Worker sizing:** Validate worker type and worker count against actual workload needs. Avoid oversizing jobs by default.
- **Subnet capacity:** Ensure the selected subnet has adequate free addresses for peak concurrent runs plus other consumers and operational headroom. Consider a larger subnet or a dedicated Glue subnet when network design permits.
- **Cleanup latency:** Measure the environment's actual release delay from CloudTrail instead of assuming immediate reuse or inserting an arbitrary fixed sleep.
- **Deployment lifecycle:** Do not equate CloudFormation stack deletion with termination of every Glue run or completion of every network cleanup operation. Drain/verify runs and cleanup before aggressive redeployment.
- **Monitoring:** Alert on low available IPv4 addresses, growth in unused Glue-associated ENIs, failed job starts, queue wait time, concurrent runs, and unusually long cleanup delay.

### References for this incident

- [AWS re:Post — Resolve the subnet free-address error in AWS Glue](https://repost.aws/knowledge-center/glue-specified-subnet-free-addresses) — causes, worker/address capacity, ENI cleanup timing, CloudTrail method, and job queuing.
- [AWS re:Post — AWS Glue does not clean up network interfaces](https://repost.aws/questions/QUrmpoQEFxRwWvt5Es6nGmaA/aws-glue-does-not-clean-up-network-interfaces) — community incident discussion; useful as a secondary signal, not definitive service documentation.


---

<!-- Moved verbatim from the interviewer-only section in 05-aws-cloud/questions/03-aws-glue-video-call-elimination-round.md. -->

# Interviewer Answer Key and Scoring Rubric

**Interviewer-only section.** Do not share this section with candidates during the interview. Score observable reasoning, not exact wording. A strong senior engineer may ask clarifying questions, state assumptions and explain what evidence would confirm a hypothesis.

## Format and scoring
40 minutes: Q001 7 min; Q002 9 min; Q003 7 min; Q004 8 min; Q005 9 min.

Score each question 0–4:
- 0: Fundamental misconception or no workable approach.
- 1: Service names and polished generalities, no operational sequence.
- 2: Plausible but misses a major failure mode or cannot validate.
- 3: Correct sequence, relevant evidence, safe recovery and trade-offs.
- 4: Precise operational reasoning, anticipates edge cases and proposes tests/controls.

Suggested pass bar: 15/20, with no score below 2 on bookmarks or publication correctness. For independent senior ownership, target 17/20. Calibrate to the role.

<a id="answer-q-aws-glue-vc-001"></a>
## Q-AWS-GLUE-VC-001 — Prove You Personally Owned a Glue Pipeline
[Back to question](../questions/aws-glue-questions.md#q-aws-glue-vc-001)

**Expected answer:** Reconstruct source/arrival contract → trigger/orchestrator → Glue job type and runtime → script/dependencies → Catalog/connection → target → downstream hand-off. Explain deployment, run identification, monitoring and correctness checks. Separate personal implementation decisions from platform-team responsibilities.

**Answers to the probes**
1. **Personal ownership:** Name a concrete script/module, configuration, deployment change, test, incident fix or design decision. Explain the trade-off and what you personally changed. “I led the team” without an artifact or decision is not evidence.
2. **Workload and measurements:** Give approximate input bytes, file/object count and size distribution, records, worker type/count, concurrency, duration, retries, output volume and freshness objective. Distinguish measured Glue/CloudWatch metrics from estimates. Explain why the capacity was adequate.
3. **Incident and validation:** Reconstruct symptom → first evidence → hypothesis → test → root cause → change → regression protection. Identify the run ID, logs/metrics, source manifest/control totals and target reconciliation used to prove recovery.

**Red flags:** Lists services but cannot reconstruct a real run; cannot identify personal contribution; invents precise metrics; has no failure, replay or release-regression example.

**Score:** 0 no credible example; 1 service catalogue; 2 plausible but weak evidence; 3 specific pipeline and incident; 4 clear ownership, telemetry, recovery and learning.

---

<a id="answer-q-aws-glue-vc-002"></a>
## Q-AWS-GLUE-VC-002 — Bookmarks Enabled, Yet Rows Are Missing
[Back to question](../questions/aws-glue-questions.md#q-aws-glue-vc-002)

**Expected first-five-check sequence**
1. **Establish the run:** job name, run ID/attempt, script and job-parameter version, bookmark option, source type/path/table and last known-good run.
2. **Check bookmark lifecycle:** confirm job.init() is called, the run reached job.commit(), and inspect success/failure history. A green job alone does not prove the sink contains a complete batch.
3. **Compare source identity and transformation context:** inspect transformation_ctx for each stateful source/transform. The scenario changes the source prefix but retains the old context; this can reuse old bookmark state and skip data.
4. **Inspect source change semantics:** for S3, compare object keys, last-modified times, manifests and producer behavior. Overwriting an existing key is not the same as publishing an immutable new object. For JDBC, inspect bookmark keys, ordering and source-side updates/deletes.
5. **Reconcile the sink:** compare source manifest/counts/control totals with output files/rows and the last committed batch. Determine whether output was written before bookmark state was committed, or bookmark state advanced while downstream publication failed.

job.init() loads bookmark state. transformation_ctx identifies state for a source/transform element. job.commit() saves bookmark state changes; AWS documents bookmark state elements as saved atomically at commit. That atomic bookmark-state save is **not** a distributed transaction covering arbitrary S3 output, Catalog changes, Snowflake writes and notifications.

For supported S3 sources, bookmarks use object last-modified timestamps. Modified objects can be reprocessed. Immutable/versioned object keys and producer batch manifests make replay safer. For JDBC, bookmarks compare configured key columns against saved values. Keys must meet documented monotonicity requirements; bookmarks are incremental-read tracking, not general CDC, and do not automatically detect updates/deletes to rows already read.

**Answers to the probes**
1. Explain the lifecycle above, including the failure window between writing output and committing bookmark state. Do not claim sink and bookmark commit are one transaction.
2. JDBC requires suitable bookmark key columns and source assumptions. A monotonically increasing key can find later inserts; it does not by itself detect an update to an older key or a delete. Use CDC/change tracking or a source-side update strategy when those changes matter.
3. Do not reset immediately. Preserve evidence; isolate the logical batch; plan a controlled rewind/reset only if necessary; backfill into separate output; deduplicate/merge idempotently; reconcile keys, counts and totals; publish only after validation. Explain how duplicates are prevented if the prior sink write partly succeeded.

**Red flags:** “Bookmarks guarantee end-to-end exactly once”; “just reset and rerun”; assumes JDBC bookmarks capture updates/deletes; cannot explain the source/context failure.

**Score:** 0 false exactly-once model; 1 feature name only; 2 knows lifecycle but misses sink failure; 3 safe diagnosis/replay; 4 handles mutable objects, state migration and reconciliation.

---

<a id="answer-q-aws-glue-vc-003"></a>
## Q-AWS-GLUE-VC-003 — Crawler Changed the Schema and Broke Consumers
[Back to question](../questions/aws-glue-questions.md#q-aws-glue-vc-003)

**Expected answer:** Separate schema discovery from schema governance. A crawler infers Catalog metadata from discovered data; inference is useful for discovery but should not silently redefine a curated consumer contract. Classify changes as additive nullable field, incompatible physical-type change, malformed value or producer contract violation. Quarantine malformed records rather than silently dropping/casting them.

**Answers to the probes**
1. **DynamicFrame vs DataFrame:** DynamicFrames can represent inconsistent records and choice types and provide Glue-specific transforms. Use ResolveChoice/explicit mapping to resolve ambiguous types deliberately. Resolve choice types before conversion, either with ResolveChoice or the ResolveOption list accepted by toDF(); then use DataFrame casts/validation or an explicitly supplied schema at the reader boundary where appropriate. toDF() options resolve DynamicFrame choice types; they are not CSV/JSON reader options. Neither abstraction validates business meaning or protects consumers from incompatible changes automatically.
2. **Crawler vs owned schema:** Use crawlers for discovery, landing-zone metadata or controlled exploration. For curated tables, define an owner, compatibility policy, schema version/change review and deployment process. Do not let a scheduled crawler race with production schema deployment and overwrite a contract.
3. **Safe rollout:** Publish a compatible additive change first where possible; otherwise version the contract/table or create a migration view/table. Validate old and new consumers, deploy in controlled order, monitor adoption and retain rollback. Keep malformed records in quarantine with reason and source identity.

**Red flags:** “Crawler guarantees the correct schema”; DynamicFrame is always faster/better; silently casts/drops malformed values; no consumer compatibility or rollout strategy.

**Score:** 0 no schema model; 1 definitions only; 2 partial contract; 3 controlled evolution; 4 ownership, quarantine and coordinated rollout.

---

<a id="answer-q-aws-glue-vc-004"></a>
## Q-AWS-GLUE-VC-004 — Glue Job Is Green, Dataset Is Wrong
[Back to question](../questions/aws-glue-questions.md#q-aws-glue-vc-004)

**Expected answer:** Separate three states: (1) execution — the Glue run completed; (2) data acceptance — quality rules and domain reconciliations passed; (3) publication — a complete validated logical batch is committed and safe for consumers.

Use a deterministic batch ID, isolated staging output, validation and a durable publication boundary such as a manifest/commit marker or transactional table commit. Consumers must read only committed batches, not list a prefix while files are being written. A multi-object S3 write is not one atomic dataset transaction.

**Answers to the probes**
1. **Execution vs quality vs publication:** successful run status establishes execution only. A DQ ruleset result establishes only the checks actually evaluated. Publication requires a complete batch, successful reconciliation and a durable commit/manifest that downstream readers honor.
2. **DQDL vs domain reconciliation:** DQDL can express checks such as IsComplete, IsUnique, RowCount, ColumnValues and supported ReferentialIntegrity rules. Use custom Spark/SQL or source-target reconciliation for domain totals, CDC sequence/order rules, cross-system balance checks, complex conditional expectations and completeness against an external producer manifest. Explain thresholds and why a passing percentage may still permit unacceptable missing records.
3. **Overlap and duplicate notification:** use a stable logical batch ID, concurrency/fencing (for example a configured job concurrency limit plus durable batch-level coordination where needed), idempotent writes and idempotent notification/consumer handling. Glue Workflows and triggers orchestrate dependencies; they are not a distributed lock or multi-file transaction. A retry must detect an already committed batch and must not publish it twice.

**Recovery:** Identify files from each attempt, fence concurrent attempts, isolate incomplete output, replay the same logical batch idempotently, reconcile counts/keys/totals, write the commit marker once, then notify downstream. Do not delete or overwrite shared output blindly.

**Red flags:** job success means data is correct; consumers list a shared prefix during writes; blind retries; DQ score treated as end-to-end reconciliation; no concurrency or duplicate-delivery design.

**Score:** 0 no execution/publication distinction; 1 retries/alerts only; 2 quality checks but no commit boundary; 3 staging/validation/publication; 4 also concurrency and duplicate delivery.

---

<a id="answer-q-aws-glue-vc-005"></a>
## Q-AWS-GLUE-VC-005 — Private JDBC Connection Fails After Deployment
[Back to question](../questions/aws-glue-questions.md#q-aws-glue-vc-005)

**Expected diagnostic sequence**
- **DNS:** resolve the database endpoint using the VPC DNS configuration.
- **Network:** verify VPC/subnet, route tables, security-group egress and database ingress, NACLs, return path, peering/TGW if relevant, and available subnet IP capacity. Glue creates ENIs in the configured subnet; IP exhaustion can prevent job networking. Also verify the Glue ENI security group has the required self-referencing inbound ALL TCP rule for driver/executor communication, scoped to that same security group rather than the world.
- **AWS service access:** if the job needs S3 from a private subnet, verify the required VPC endpoint or NAT path. Check Secrets Manager/KMS endpoint or NAT access as appropriate.
- **TLS/driver:** verify hostname/certificate trust, protocol compatibility, JDBC driver version and connection properties.
- **Authentication/authorization:** check secret rotation/retrieval, database login, grants, IAM role and KMS key policy.
- **Deployment parity:** compare environment-specific connection properties, subnet/security-group IDs, secret ARN, artifact version and job parameters.

**Answers to the probes**
1. Use error shape and evidence to isolate DNS resolution, connection timeout/refusal, TLS handshake/certificate, authentication failure and database authorization. Do not respond to every failure by opening all ports or granting broad permissions.
2. The **Glue job execution role** needs permission to retrieve the secret (for example, secretsmanager:GetSecretValue) and, when a customer-managed KMS key is used, permission to decrypt with that key (for example, kms:Decrypt), subject to the key policy/grant and any secret resource policy. The database credential separately needs appropriate database grants. A Glue Connection supplies connection/network properties such as VPC, subnet, security groups and JDBC details; it does not itself grant IAM, KMS or database privileges.
3. Manage repeatable jobs, roles/policies, connections, networking and triggers in CloudFormation. Keep secret values out of templates, job arguments and logs; reference a secret. Promote immutable script/dependency artifacts and detect console drift. CloudFormation rollback does not rewind bookmark state or undo data already written/published.

**Red flags:** AdministratorAccess as first response; confuses Glue Connection with database grants; cannot distinguish timeout/DNS/TLS/auth; stores plaintext secrets; assumes infrastructure rollback reverses runtime/data state.

**Score:** 0 broad permission fix; 1 generic IAM; 2 partial diagnosis; 3 least-privilege sequence; 4 includes deployment parity, drift and runtime-state separation.

---

## Elimination signals
Not senior-ready for independent Glue ownership if, after neutral clarification, the candidate claims end-to-end exactly-once bookmarks, cannot explain source/context effects, treats job success as dataset publication, has no replay/reconciliation strategy, routinely proposes AdministratorAccess, or cannot identify personal implementation ownership.

One forgotten API name is not decisive. Look for causal reasoning, safe assumptions and willingness to correct a hypothesis.

## Official references
- [Glue bookmarks overview and state behavior](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Bookmarks in Glue scripts and transformation context](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [Glue DynamicFrame toDF and ResolveOption behavior](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)
- [Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html)
- [DQDL rule reference](https://docs.aws.amazon.com/glue/latest/dg/dqdl.html)
- [DQDL ReferentialIntegrity rule](https://docs.aws.amazon.com/glue/latest/dg/dqdl-rule-types-ReferentialIntegrity.html)
- [Glue network access to data stores](https://docs.aws.amazon.com/glue/latest/dg/start-connecting.html)
- [Troubleshooting Glue connection issues and self-referencing security groups](https://docs.aws.amazon.com/glue/latest/dg/troubleshooting-connection.html)
- [DynamicFrame toDF and ResolveOption behavior](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)
- [Glue job properties](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [CloudFormation AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)

Verify feature availability against the selected Glue version and Region.

---

<!-- Restored from original source blob b652b70a0aaf105508e2f14afb3424c7ca8e2c6d and separated into interviewer reference. -->

# AWS Glue — Job Types, Runtime, Worker Capacity, CloudFormation and CI/CD: Interviewer Reference

# AWS Glue Job Types, Runtime Versions, CloudFormation and CI/CD — Senior Engineer Deep Dive

**Audience:** 10–15 years of data engineering experience  
**Version checked:** 8 December 2026. Re-check AWS documentation before production use.

## 1. Job-type vocabulary

AWS documents three top-level Glue job types:

1. **Spark** — batch ETL (command glueetl) or streaming ETL (gluestreaming).
2. **Python Shell** — single-node Python (pythonshell), not a Spark cluster.
3. **Ray** — distributed Python/Ray (glueray), subject to the availability restriction below.

Calling these “four job types” is understandable when Spark batch and streaming are listed separately for comparison. Technically, batch and streaming share the Spark engine and many job properties.

| Mode | Command.Name | Engine | Typical use |
|---|---|---|---|
| Spark ETL batch | glueetl | Apache Spark; PySpark or Scala | Distributed joins, aggregations and batch ETL |
| Spark streaming | gluestreaming | Spark Structured Streaming | Continuous/micro-batch event processing |
| Python Shell | pythonshell | Plain Python, single managed environment | API calls, lightweight orchestration and metadata tasks |
| Ray | glueray | Distributed Ray tasks/actors | Existing Ray workloads in eligible accounts |

**Interview trap:** Distinguish job type, command, Glue runtime version, engine version, worker type and job arguments. They are different configuration dimensions.

## 2. Latest documented runtime / availability matrix

| Mode | Current documented runtime position | Important qualification |
|---|---|---|
| Spark ETL batch | Glue 6.1 — Spark 4.1.3, Python 3.14, Scala 2.13.17, Java 17 | Glue version selects Spark/Python runtime. Test connectors, JARs, wheels and SQL behavior before upgrading. |
| Spark streaming | Glue 6.1 — same Spark/Python/Scala/Java base | Streaming is a Spark command, not a separate Spark release. Real-time mode has additional restrictions. |
| Python Shell | Python 3.9 | GlueVersion does not select or upgrade the Python Shell interpreter. Set Command.PythonVersion to 3.9. |
| Ray | Ray2.4 — Ray 2.4.0 / Python 3.9 | GlueVersion must be 4.0+, but Command.Runtime selects the Ray runtime. Glue for Ray closed to new customers on 30-Apr-2026; existing eligible customers can continue. |

**Do not repeat “Glue 6.0 is latest”.** Glue 6.1 is the latest Spark Glue version in the AWS migration documentation checked for this playbook. Python Shell remains Python 3.9. Ray2.4 remains the documented Ray runtime, but Glue for Ray is closed to new customers.

### Glue 6.1 upgrade checks

- Python 3.13 → 3.14: validate third-party package support, wheels and native extensions.
- Spark 4.1.1 → 4.1.3: test SQL/DataFrame behavior and connector compatibility, not just whether the script starts.
- Java remains major version 17; Scala remains 2.13.17.
- Rebuild custom JARs/JNI/native dependencies if they rely on Spark internals or architecture-specific binaries.
- Glue 6.1 defaults new Spark jobs without an explicit worker type to Graviton/arm64. Validate native libraries and wheel architecture.
- Test correctness, performance, permissions, network connectivity and replay before promotion.

## 3. Worker types, DPU defaults, driver/executor sizing and limits

This is a frequent senior-interview trap: **DPU, worker, executor, core and task are not interchangeable units.** A DPU describes a Glue capacity unit; a worker is a provisioned node; a Spark executor is a JVM process; an executor core is a concurrent task slot (approximately one task per core); a task processes one partition in a stage.

### 3.1 Spark worker types

A standard DPU represents 4 vCPUs and 16 GB memory. An R worker uses memory-optimized DPUs (M-DPUs): 4 vCPUs and 32 GB per M-DPU. Disk figures below are approximate provisioned / free local disk from AWS documentation; they are not durable storage.

| Worker type | DPU per worker | vCPU per worker | Memory per worker | Local disk (approx.) | Typical fit / availability |
|---|---:|---:|---:|---:|---|
| G.025X | 0.25 DPU | 2 | 4 GB | 84 / 34 GB free | Low-volume Spark Streaming only; Glue 3.0+ |
| G.1X | 1 DPU | 4 | 16 GB | 94 / 44 GB free | General-purpose Spark batch; common starting point |
| G.2X | 2 DPUs | 8 | 32 GB | 138 / 78 GB free | More CPU/memory per executor |
| G.4X | 4 DPUs | 16 | 64 GB | 256 / 230 GB free | Large joins, aggregations and heavier transformations; Glue 3.0+ in supported Regions |
| G.8X | 8 DPUs | 32 | 128 GB | 512 / 485 GB free | Large, demanding Spark workloads; Glue 3.0+ in supported Regions |
| G.12X | 12 DPUs | 48 | 192 GB | 768 / 741 GB free | Very large batch workloads; Glue 4.0+ in supported Regions |
| G.16X | 16 DPUs | 64 | 256 GB | 1,024 / 996 GB free | Largest general-purpose batch worker; Glue 4.0+ in supported Regions |
| R.1X | 1 M-DPU | 4 | 32 GB | 94 / 44 GB free | Memory-heavy batch workloads; Glue 4.0+ in supported Regions |
| R.2X | 2 M-DPUs | 8 | 64 GB | 138 / 78 GB free | Memory-heavy joins, aggregations and caching |
| R.4X | 4 M-DPUs | 16 | 128 GB | 256 / 230 GB free | Large memory-heavy workloads |
| R.8X | 8 M-DPUs | 32 | 256 GB | 512 / 485 GB free | Very large memory-heavy workloads |

AWS documents one Spark executor per G/R worker for these worker types. G.025X is a special low-volume streaming option; do not assume it is available for batch jobs. R workers trade a higher memory-to-vCPU ratio for memory-intensive workloads; they are not a generic cure for skew or inefficient joins. G.12X/G.16X and R workers can have higher startup latency.

**Graviton:** On Glue 6.0+, supported G/R worker types can use the `.GRAVITON` suffix (arm64), with the same advertised DPU/vCPU/memory shape. Streaming on Graviton supports only G.1X.GRAVITON and G.2X.GRAVITON in the documented matrix. Without the suffix, the corresponding worker type is x86. Validate Python wheel ABI, native libraries, JNI and connector binaries for arm64. Regional/account availability must be checked.

### 3.2 Which capacity setting applies to each job type?

| Job command | Capacity setting | Documented baseline/default | What it means |
|---|---|---|---|
| `glueetl` Spark batch | `WorkerType` + `NumberOfWorkers` | No universal DPU default should be assumed; set both explicitly. Console/usage-profile defaults can differ. | Total configured worker capacity is derived from worker size × worker count. |
| `gluestreaming` Spark streaming | `WorkerType` + `NumberOfWorkers` | Same worker model; G.025X is available for low-volume streaming. | Capacity is long-lived; size for sustained state, throughput and micro-batch latency, not just batch input size. |
| `pythonshell` | `MaxCapacity` | 0.0625 DPU by default; supported values are 0.0625 or 1 DPU. | Single managed Python environment; no Spark driver/executor fleet. |
| `glueray` | `WorkerType: Z.2X` + `NumberOfWorkers` | No Spark DPU default; specify worker count and, if needed, `--min-workers`. | Each Z.2X is 2 M-DPUs, 8 vCPUs, 64 GB and up to 8 Ray workers. Ray is not Spark. |

**Legacy capacity model:** For Glue 1.0 and earlier, Spark jobs used the `Standard` worker / `MaxCapacity` model. The API documents 2–100 DPUs for Spark ETL/streaming in that legacy model, with a 10-DPU default. Do not apply that legacy default to a modern Glue 2.0+ job configured with `WorkerType` and `NumberOfWorkers`. For modern Spark jobs, omit `MaxCapacity`; do not combine it with `WorkerType`/`NumberOfWorkers`.

**Defaults are not the same as limits.** AWS Glue usage profiles can set an administrator-defined default, minimum, maximum and allowed worker types. Those profile values are policy controls for users assigned to the profile, not universal service defaults. For reproducible IaC, explicitly specify `WorkerType` and `NumberOfWorkers` for Spark, `MaxCapacity` for Python Shell, and `Z.2X` plus `NumberOfWorkers` for eligible Ray jobs.

### 3.3 Spark driver and executor calculation

For Glue 3.0+ Spark jobs, AWS Prescriptive Guidance describes one worker as reserved for the Spark driver. The remaining workers host Spark executors. Each G/R worker provides one executor; the executor's advertised core capacity follows the worker vCPU count.

For a fixed-size Spark job, use this as the planning calculation:

```text
driver_workers          = 1
executor_workers        = NumberOfWorkers - 1
executors_per_worker    = 1
executor_count          = NumberOfWorkers - 1
executor_cores          = vCPUs_per_worker
total_executor_cores    = (NumberOfWorkers - 1) * vCPUs_per_worker
approx_task_slots       = total_executor_cores
configured_DPU          = NumberOfWorkers * DPU_per_worker
configured_M_DPU        = NumberOfWorkers * M_DPU_per_worker   # R workers
```

The driver is not an executor and does not contribute executor task slots. The driver worker still consumes a worker allocation and contributes to configured capacity. The calculation is a sizing model, not a guarantee that every slot is busy: actual executor allocation, Spark settings, dynamic/managed scaling, task count, skew and available partitions determine observed parallelism. A stage with 10 tasks cannot use 100 available task slots.

**Worked examples (fixed worker count, no scaling):**

| Configuration | Configured worker capacity | Driver | Executors | Cores per executor | Approx. concurrent executor task slots |
|---|---:|---:|---:|---:|---:|
| G.1X × 10 workers | 10 DPU; 40 vCPU; 160 GB nominal worker memory | 1 × G.1X | 9 | 4 | 36 |
| G.2X × 10 workers | 20 DPUs; 80 vCPU; 320 GB nominal worker memory | 1 × G.2X | 9 | 8 | 72 |
| G.4X × 10 workers | 40 DPUs; 160 vCPU; 640 GB nominal worker memory | 1 × G.4X | 9 | 16 | 144 |
| R.2X × 10 workers | 20 M-DPUs; 80 vCPU; 640 GB nominal worker memory | 1 × R.2X | 9 | 8 | 72 |
| G.025X × 10 workers (streaming only) | 2.5 DPU; 20 vCPU; 40 GB nominal worker memory | 1 × G.025X | 9 | 2 | 18 (planning estimate; verify actual runtime) |

Memory in this table is the worker's advertised physical memory, **not** the Spark executor heap size. Spark reserves memory for the OS, JVM overhead, off-heap/native use, Python workers and Glue runtime components. Do not tell an interviewer that a G.1X executor has a 16-GB Spark heap. Obtain actual executor/driver memory from Spark UI, Spark configuration and runtime metrics.

**Example calculation — G.1X, 10 workers:**

- Total configured capacity = 10 workers × 1 DPU = 10 DPU.
- One worker is assigned to the driver.
- Executor workers = 10 − 1 = 9.
- One executor per worker gives 9 executors.
- Each G.1X executor has 4 vCPUs, so approximate task slots = 9 × 4 = 36.
- A sensible initial partition target for a well-balanced stage might be a multiple of 36 (for example 72–144 tasks to allow more than one wave), but partition sizing must consider bytes per partition, skew, task duration and shuffle cost. It is not a fixed AWS rule.

**Managed scaling / auto scaling changes the arithmetic during a run.** With managed scaling profile `balanced`, AWS says the run starts with one executor, keeps at least one executor, and can grow up to `NumberOfWorkers - 1` because one worker hosts the driver. Therefore, the table above is the configured maximum shape, not necessarily the resources used from minute one. Inspect actual executor counts and worker allocation over time in Spark UI/CloudWatch. Do not multiply the maximum worker count by cores and claim all those slots were present throughout the run.

### 3.4 Minimums, maximums and how to choose assignments

- The Glue usage-profile parameter for Number of workers has a minimum allowed value of 1; an administrator can configure a lower/higher policy maximum and a default. The profile maximum is not the same thing as the account's Glue service quota.
- For a useful distributed Spark cluster, plan for at least **2 workers**: one driver worker plus at least one executor worker. A value of 1 is not a useful parallel Spark fleet and leaves no executor worker under the driver-reservation model.
- There is no single safe maximum worker count to memorize for every account, Region, Glue version and worker type. The effective maximum is constrained by the job/API validation, supported worker/Glue/Region combinations, usage profile, account-level concurrent DPU quota, VPC subnet IP availability and service capacity. Request quota increases where supported; do not treat an old whitepaper's example limits as universal hard limits.
- AWS guidance has historically used examples such as 299 G.1X workers or 149 G.2X workers for sizing illustrations. Those are not a substitute for checking the current account/Region quotas and API validation, and they should not be generalized to G.4X/G.8X/G.12X/G.16X or R workers.
- For Python Shell, the documented capacity choices are exactly 0.0625 or 1 DPU; it has no worker-count or executor calculation.
- For Ray, each Z.2X worker has 8 Ray workers (one per vCPU); `NumberOfWorkers` is the available worker-node count and `--min-workers` sets a minimum. Ray's autoscaler and M-DPU quota govern its usable capacity; do not apply Spark's driver-plus-executors formula to Ray.
- For Spark Streaming, G.025X is available for low-volume jobs, while other worker types follow the Spark worker model. Choose capacity from sustained input rate, state-store size, micro-batch duration, checkpoint/storage throughput and backlog recovery requirements.

**Sizing method expected from a senior engineer:**

1. Start from measured input volume and format/splittability, not just compressed S3 size.
2. Inspect the actual number of input partitions and stage tasks; one large unsplittable gzip object can leave most executors idle.
3. Estimate parallel slots from the worker shape, then provide enough partitions for multiple task waves without creating tiny-task overhead.
4. Measure peak executor memory, shuffle spill, GC, skew, disk pressure, source/target throughput and driver memory separately.
5. Increase worker count when there is enough parallel work; increase worker size when per-executor CPU/memory/disk requirements justify it. Consider R workers only when evidence points to memory pressure.
6. Run controlled tests at two or more configurations and compare elapsed time, failure rate and cost per successfully processed unit. Do not assume doubling workers halves runtime.

**Interview calculation prompt:** “A Glue 5/6 Spark batch job is configured as G.2X with 12 workers. Calculate configured DPUs, driver workers, executor count, cores per executor and theoretical concurrent task slots. Then explain why the Spark UI may show fewer active tasks.”

**Expected calculation:** 12 × 2 = 24 DPUs; 1 driver worker; 11 executor workers; 11 executors; 8 cores per executor; 88 theoretical task slots. Fewer active tasks can result from fewer input/shuffle partitions, skew, stage dependencies, source throttling, insufficient parallelism, idle time between micro-batches, or executor scaling not yet reaching the configured maximum.

**Do not accept these shortcuts:**
- “10 workers means 10 executors.” Under the Glue 3.0+ driver-reservation planning model, 10 workers means 1 driver worker + up to 9 executor workers.
- “10 G.2X workers means 10 DPUs.” It means 20 DPUs.
- “R.2X is 2 DPUs with 32 GB.” It is 2 M-DPUs, 8 vCPUs and 64 GB.
- “A DPU is an executor.” DPU is a capacity accounting unit.
- “More workers always improve performance.” Not if the workload has too few partitions, skew, a serial bottleneck or source/target limits.
- “The maximum is always 299.” Maximum usable workers are constrained by the current API, account, Region, quotas, profile and network capacity.

## 4. CloudFormation reference — four modes and engine-specific parameters

This is an **educational parameter catalogue**, not a deploy-ready production stack. It assumes the role, bucket, prefixes and artifacts already exist. The Ray resource is only for accounts eligible before the new-customer closure; omit it for new accounts.

CloudFormation creates/updates Glue job definitions. It does **not** upload scripts, wheels, JARs or virtual environments. CI must publish those artifacts before the stack references the release prefix.

~~~yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: AWS Glue job-mode parameter catalogue; not a complete production stack

Parameters:
  GlueServiceRoleArn:
    Type: String
  ScriptsBucketName:
    Type: String
  ArtifactRelease:
    Type: String
    Description: Immutable release ID such as a Git commit SHA

Resources:
  # 1. SPARK BATCH — Glue 6.1 / Spark 4.1.3 / Python 3.14
  SparkBatchJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-spark-batch']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 4
      ExecutionClass: STANDARD
      Timeout: 60
      MaxRetries: 1
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: glueetl
        PythonVersion: '3'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/spark_batch.py']]
      DefaultArguments:
        # PyPI packages: pin exact versions in production
        '--additional-python-modules': 'pydantic==2.9.2,requests==2.32.3'
        '--python-modules-installer-option': '--no-cache-dir'
        # Individual Python distributions / source files
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/etl_utils.zip']]
        # JVM dependencies and driver/executor classpath
        '--extra-jars': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/jars/custom-jdbc-driver.jar']]
        # Driver-side configuration/data files
        '--extra-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/config/job-config.json']]
        # Service-generated virtual environment, Glue 6.0+
        '--python-virtual-env-storage-prefix': !Join ['', ['s3://', !Ref ScriptsBucketName, '/venv-cache/spark-batch/']]
        '--datalake-formats': 'iceberg'
        '--conf': 'spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions'
        '--job-bookmark-option': 'job-bookmark-enable'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/spark-batch/']]
        '--enable-metrics': ''
        '--enable-continuous-cloudwatch-log': 'true'
        '--enable-spark-ui': 'true'
        '--spark-event-logs-path': !Join ['', ['s3://', !Ref ScriptsBucketName, '/spark-ui-events/']]
        '--enable-observability-metrics': 'true'
        '--enable-auto-scaling': 'true'
        # Custom script args; parse with getResolvedOptions
        '--ENV': 'production'
        '--TARGET_DB': 'analytics_gold'

  # 2. SPARK STREAMING — normal micro-batch example.
  # The script reads CHECKPOINT_URI and applies it in writeStream.option().
  SparkStreamingJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-spark-streaming']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 4
      Timeout: 120
      MaxRetries: 0
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: gluestreaming
        PythonVersion: '3'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/spark_streaming.py']]
      DefaultArguments:
        '--additional-python-modules': 'fastavro==1.9.7'
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/stream_parsers.zip']]
        '--extra-jars': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/jars/source-connector.jar']]
        '--python-virtual-env-storage-prefix': !Join ['', ['s3://', !Ref ScriptsBucketName, '/venv-cache/spark-streaming/']]
        '--datalake-formats': 'iceberg'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/spark-streaming/']]
        '--enable-metrics': ''
        '--enable-continuous-cloudwatch-log': 'true'
        '--enable-spark-ui': 'true'
        '--spark-event-logs-path': !Join ['', ['s3://', !Ref ScriptsBucketName, '/spark-ui-events/']]
        '--enable-auto-scaling': 'true'
        # Controls scaling decisions during micro-batches when auto scaling is enabled.
        '--auto-scale-within-microbatch': 'true'
        '--KAFKA_TOPIC': 'clickstream-events'
        '--CHECKPOINT_URI': !Join ['', ['s3://', !Ref ScriptsBucketName, '/checkpoints/', !Ref ArtifactRelease, '/clickstream/']]

  # 3. PYTHON SHELL — Python 3.9; GlueVersion does not select this interpreter
  PythonShellJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-python-shell']]
      Role: !Ref GlueServiceRoleArn
      MaxCapacity: 0.0625
      Timeout: 30
      MaxRetries: 0
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: pythonshell
        PythonVersion: '3.9'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/api_poller.py']]
      DefaultArguments:
        # library-set has NO leading --; documented values: analytics or none
        'library-set': 'analytics'
        '--additional-python-modules': 'httpx==0.27.2,tenacity==9.0.0'
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/internal_sdk.whl']]
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/python-shell/']]
        '--job-language': 'python'
        '--API_ENDPOINT': 'https://api.example.invalid'
        '--ENV': 'production'

  # 4. RAY — existing eligible Glue for Ray customers ONLY.
  # Ray2.4 = Ray 2.4.0 / Python 3.9; GlueVersion >= 4.0.
  RayJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-ray-existing-customer']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '4.0'
      WorkerType: Z.2X
      NumberOfWorkers: 3
      Timeout: 90
      MaxRetries: 0
      Command:
        Name: glueray
        PythonVersion: '3'
        Runtime: Ray2.4
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/ray_job.py']]
      DefaultArguments:
        '--pip-install': 'pandas==2.0.3,scikit-learn==1.3.2'
        '--s3-py-modules': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/ray_modules/feature_engineering.whl']]
        '--working-dir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/ray_working_dir.zip']]
        '--min-workers': '1'
        # Percentage of free worker-node memory reserved for the Ray object store (1–100).
        '--object_store_memory_worker': '40'
        # Example disk spill configuration; for S3 spilling use the documented smart_open JSON form
        # and grant the Glue role access to the spill bucket.
        '--object_spilling_config': '{"type":"filesystem","params":{"directory_path":"/tmp/ray-spill"}}'
        '--logging_configuration': '{}'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/ray/']]
        '--BATCH_SIZE': '50000'
~~~

**Template limitations:** This does not create the IAM role, bucket, KMS key, Glue connections, VPC endpoints, security groups, Catalog databases, Lake Formation grants, schedules, workflows or alarms. It does not upload scripts or dependencies. It is not a production stack. Ray is included only for existing eligible customers.

## 5. Parameter comparison at a glance

| Capability | Spark batch | Spark streaming | Python Shell | Ray |
|---|---|---|---|---|
| Command | glueetl | gluestreaming | pythonshell | glueray |
| Runtime selector | GlueVersion | GlueVersion | Command.PythonVersion 3.9 | Command.Runtime Ray2.4; GlueVersion >= 4.0 |
| Compute | WorkerType + NumberOfWorkers | WorkerType + NumberOfWorkers | MaxCapacity 0.0625 or 1.0 | Z.2X + NumberOfWorkers |
| PyPI packages | --additional-python-modules | --additional-python-modules | --additional-python-modules (PyPI only) | --pip-install |
| S3 Python distributions | --extra-py-files | --extra-py-files | --extra-py-files | --s3-py-modules |
| Python environment | --python-virtual-env (Glue 5.0+); --python-virtual-env-storage-prefix (Glue 6.0+) | Same Spark capabilities; check streaming compatibility | Not Spark venv feature | Ray runtime dependency model |
| JVM JARs | --extra-jars | --extra-jars | Not applicable | Not applicable |
| Extra files | --extra-files | --extra-files | Not supported | Use Ray working-dir/module distribution |
| Table formats | --datalake-formats where supported | --datalake-formats where supported | No Spark integration | No Glue Spark integration |
| Incremental state | Glue bookmarks for supported sources | Structured Streaming checkpoint in script | No Glue bookmarks | No equivalent Glue ETL bookmark |
| Spark UI | --enable-spark-ui | --enable-spark-ui | Not applicable | Ray/Glue Ray observability |
| Autoscaling | Spark auto scaling where supported | Micro-batch only; not real-time mode | No worker fleet | Ray worker controls such as --min-workers |

### Parameter gotchas to grill

1. **--additional-python-modules vs --extra-py-files:** former installs packages; latter adds individual Python files/distributions to Python path. Python Shell supports PyPI packages with the former and S3-hosted wheel/egg distributions with the latter.
2. **Python Shell library-set has no leading --.** Documented values are analytics and none.
3. **Python Shell does not support --extra-files or job bookmarks.** Do not copy Spark arguments into it.
4. **Ray uses Ray-specific arguments:** --pip-install, --s3-py-modules, --working-dir, --min-workers, --object_spilling_config and object-store memory settings. Do not assume Spark's package argument is the Ray dependency mechanism.
5. **Do not invent --ray-worker-autoscale.** Use documented Ray worker controls and understand their semantics.
6. **Streaming checkpoint belongs to the query.** In PySpark, use writeStream.option("checkpointLocation", checkpoint_uri). A custom --CHECKPOINT_URI argument is just a value the script reads; Glue does not interpret it as a built-in checkpoint option.
7. **Glue job arguments are strings.** Even booleans in DefaultArguments are passed as strings. Custom arguments must be parsed and validated by the script.
8. **--python-virtual-env and --additional-python-modules are alternative environment approaches.** Do not combine them. A prebuilt venv must contain all required packages; service-generated storage-prefix approach builds/caches an environment from additional modules.
9. **Never specify MaxCapacity together with WorkerType and NumberOfWorkers** on the same job.
10. **ExecutionClass FLEX is not universal.** AWS documents it for eligible Spark jobs (Glue 3.0+), not as a Python Shell or Ray tuning switch.
11. **Real-time mode is not ordinary streaming with a shorter trigger.** Current documented constraints include Glue 6.0+, Spark Streaming, Scala, Kafka, stateless operations, Update output mode and fixed capacity. PySpark RTM is not supported until Spark 4.2; autoscaling is incompatible.
12. **Graviton is an architecture decision.** Test wheels, native extensions, JNI/JAR dependencies and custom binaries for arm64.

## 6. CI/CD for Glue — expected engineering flow

A candidate claiming “we implemented CI/CD for Glue using CloudFormation” should draw and explain the complete path from commit to a validated production run.

~~~text
Developer branch / Pull request
          |
          v
Static checks and unit tests
  - lint / type checks
  - dependency lock and vulnerability checks
  - pure transformation tests
  - CloudFormation validation and lint
          |
          v
Build immutable release artifacts
  - Glue scripts, wheels, zip modules and JARs
  - dependency lock / inventory
  - checksums and release manifest
          |
          v
Publish to versioned S3 release prefix
  s3://artifact-bucket/releases/<git-sha>/
          |
          v
Deploy DEV using CloudFormation
  - validate template
  - create change set
  - review IAM/network/resource changes
  - execute change set
          |
          v
Run DEV smoke and integration tests
  - controlled input, run status and logs
  - schema / counts / totals
  - retry and idempotency
          |
          v
Promote SAME artifact to TEST / UAT
  - environment-specific parameters only
  - no rebuild of different source bytes
          |
          v
Production approval -> change set -> deploy
          |
          v
Post-deploy canary / controlled run
  - quality and reconciliation
  - alarms and operational hand-off
  - rollback / forward-fix decision
~~~

This can be built with CodePipeline + CodeBuild, GitHub Actions using AWS OIDC, Jenkins, GitLab CI or another orchestrator. Product names matter less than controls and evidence.

### What belongs in source control and release artifacts

- Glue Python/Scala scripts and reusable modules.
- CloudFormation templates and environment parameter files.
- Dependency declarations and lock/pinning strategy.
- Unit/integration tests and synthetic fixtures.
- Job configuration, connection references and non-secret parameters.
- Release manifest: commit SHA, checksums, Glue runtime target, Python/Spark compatibility, build ID and dependency inventory.

Do not commit passwords, access keys, private keys or plaintext secret values. Use IAM roles, Secrets Manager/Parameter Store references and KMS policies. Prefer short-lived CI credentials through OIDC/role assumption over long-lived access keys.

### Separate build, deploy and runtime validation

**Build:** lint/test code; resolve dependencies in a controlled target-compatible environment; build wheels/zip/JARs; validate Python ABI and CPU architecture; generate checksums; publish immutable artifacts. Avoid unpinned runtime dependency resolution unless intentional.

**Infrastructure deployment:** validate template; run policy/security checks; create a CloudFormation change set; inspect replacement, IAM, network and security changes; deploy job definitions, roles, connections, security configurations and triggers in dependency order. Keep secrets out of templates/logs. Detect console drift.

**Runtime validation:** start a controlled Glue run; capture job/run/release IDs, GlueVersion, script URI, arguments and input batch ID; validate schema, counts, key uniqueness, totals and business invariants; test failure/replay; verify alarms, logs, metrics, bookmarks/checkpoints and downstream readiness.

### Promotion and rollback

CloudFormation rollback is **not** data rollback. It can restore resource configuration, but does not reverse rows already written, S3 objects published, Snowflake transactions committed, external API side effects or bookmark/checkpoint state.

- Keep old immutable script/dependency artifacts so a previous release can be redeployed.
- Isolate batch outputs and make writes idempotent; publish only after validation.
- Use a forward-fix or data compensation/backfill plan for side effects.
- Plan bookmark/checkpoint compatibility and controlled backfill separately.
- Document infrastructure rollback, application artifact rollback and data recovery as separate procedures.

<a id="q-glue-cicd-001"></a>

## Q-GLUE-CICD-001 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-001)

**Expected answer:** source trigger and promotion policy; build/test/package stages; immutable artifacts identified by commit and checksum; separate environment deployment/approval; post-deploy data validation; evidence of personal implementation ownership.

**Red flags:** “CodePipeline deploys it” with no stages; rebuilds different bytes per environment; edits production scripts manually; cannot identify artifact/run ID.

**Score 0–4:** 3+ requires coherent pipeline and artifact trace; 4 requires reproducibility and operational validation.

---

---

<a id="q-glue-cicd-002"></a>

## Q-GLUE-CICD-002 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-002)

**Expected answer:** CloudFormation manages the Glue resource and ScriptLocation property; it does not build/upload script bytes. CI must publish code and dependencies first, then deploy a job definition referencing an immutable release path. A run manifest/log should identify release, commit, script URI, dependency versions/checksums, parameters and run ID. Avoid mutable latest/ paths as the only release identity.

**Red flags:** believes CloudFormation packages Python; uses shared mutable script keys; cannot map a run to a commit.

**Score 0–4:** distinguish infrastructure deployment from artifact delivery.

---

---

<a id="q-glue-cicd-003"></a>

## Q-GLUE-CICD-003 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-003)

**Expected answer:** Glue 6.1 uses Python 3.14 and Spark 4.1.3; native wheels must match Python ABI and architecture. Validate transitive dependencies, classpaths and connector compatibility. Pin dependencies, build/test against target runtime, generate an inventory and promote identical artifacts. Check JAR compatibility with Spark/Scala/Java; test x86/arm64 if using Graviton.

**Red flags:** Python version is irrelevant; copies a venv built for another OS/runtime; upgrades everything to latest in production; assumes Scala 2.12 JAR compatibility with Scala 2.13.

**Score 0–4:** strong answer includes ABI, architecture and reproducible-build reasoning.

---

---

<a id="q-glue-cicd-004"></a>

## Q-GLUE-CICD-004 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-004)

**Expected answer:** stop and inspect template diff, logical/physical identity, replacement behavior and IAM delta. Validate impact on jobs, triggers, connections and data access. CI role deploys approved infrastructure; Glue execution role has least-privilege runtime access. Use OIDC/role assumption and secret references; require review for privilege expansion/destructive replacement.

**Red flags:** approves blindly; grants AdministratorAccess; confuses deployment/runtime roles; stores secrets in parameters/logs.

**Score 0–4:** change-set literacy and separation of duties.

---

---

<a id="q-glue-cicd-005"></a>

## Q-GLUE-CICD-005 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-005)

**Expected answer:** CloudFormation rollback is resource/configuration rollback, not a transaction across Glue state, S3, Snowflake, APIs and bookmarks/checkpoints. Identify run, release, batch, input manifest, output attempt and state history. Fence concurrent attempts; stage output; replay idempotently; deduplicate/merge by stable key or batch identity; reconcile; publish only after validation. Reset/rewind bookmark only through controlled backfill.

**Red flags:** “CloudFormation rollback undoes everything”; blind rerun; deletes shared prefix without proving ownership; no batch identity/reconciliation.

**Score 0–4:** critical senior correctness test.

---

---

<a id="q-glue-cicd-006"></a>

## Q-GLUE-CICD-006 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-006)

**Expected answer:** compatibility matrix; pure unit tests; transformation tests with explicit schemas; integration tests on target Glue runtime; JDBC/network/security tests; representative volume/skew tests; schema/count/key/control-total assertions; failure/retry/replay tests; performance baseline; canary rollout. Unit tests alone do not prove managed-runtime compatibility.

**Red flags:** “It passed pytest”; local PySpark only; no target-runtime integration or recovery plan.

**Score 0–4:** tie tests to explicit release gates and operational risk.

---

---

<a id="q-glue-cicd-007"></a>

## Q-GLUE-CICD-007 — Interviewer answer and scoring

[Back to question](../questions/aws-glue-questions.md#q-glue-cicd-007)

**Expected answer:** separate environment config from immutable application artifact. Use parameters for non-secret environment values and dynamic references/runtime secret retrieval for secrets. Detect and compare drift; determine whether manual change is needed, codify via reviewed IaC or revert in a planned deployment. Promote identical code/dependency bytes; vary only approved configuration.

**Red flags:** manually edits copied templates; commits secrets; accepts console drift; rebuilds different artifact per environment.

**Score 0–4:** drift handling and immutable promotion.

## 8. Fast elimination checklist

A candidate claiming Glue CI/CD ownership should be able to:

- Distinguish glueetl, gluestreaming, pythonshell and glueray.
- Explain that Spark batch and streaming share the Spark engine.
- State Glue 6.1 Spark/Python/Scala/Java versions and upgrade impact.
- Explain Python Shell 3.9 and why it does not use Spark workers.
- Explain Ray's new-customer closure and Ray2.4 only in the existing-customer context.
- Distinguish --additional-python-modules, --extra-py-files, --extra-jars, --extra-files, virtual environments and Ray-specific dependency arguments.
- Explain why streaming checkpoints belong in the query and how replay works.
- Draw CI pipeline stages and identify immutable artifacts.
- Explain that CloudFormation deploys job configuration but does not upload scripts or reverse data side effects.
- Separate CI deployment IAM from Glue runtime IAM.
- Describe a real deployment failure and evidence-led recovery.

**Elimination signal:** A candidate claiming independent Glue CI/CD ownership who cannot explain artifact publication, runtime compatibility, change sets, IAM separation, deployment validation and data-aware rollback is not demonstrating senior ownership.

Do not eliminate merely for forgetting an exact parameter spelling. Ask the candidate to reason from the failure and documentation. Eliminate on repeated conceptual errors, unsafe choices or inability to substantiate personal contribution.

## 9. Official AWS documentation

- [AWS Glue versions and release notes](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html)
- [Migrating Spark jobs to Glue 6.1](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html)
- [AWS Glue version support policy](https://docs.aws.amazon.com/glue/latest/dg/glue-version-support-policy.html)
- [Glue job properties — Spark](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [Glue job properties — Python Shell](https://docs.aws.amazon.com/glue/latest/dg/add-job-python.html)
- [AWS Glue for Ray availability change](https://docs.aws.amazon.com/glue/latest/dg/awsglue-ray-jobs-availability-change.html)
- [Ray job parameters](https://docs.aws.amazon.com/glue/latest/dg/author-job-ray-job-parameters.html)
- [Glue job argument reference](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-glue-arguments.html)
- [Python virtual environments in Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python-virtual-environments.html)
- [Glue worker types and Graviton](https://docs.aws.amazon.com/glue/latest/dg/worker-types.html)
- [Glue streaming and real-time mode](https://docs.aws.amazon.com/glue/latest/dg/streaming-chapter.html)
- [CloudFormation AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [CloudFormation best practices](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/best-practices.html)
- [AWS Prescriptive Guidance — CI/CD](https://docs.aws.amazon.com/prescriptive-guidance/latest/aws-caf-platform-perspective/ci-cd.html)

**Interviewer note:** This template is a study aid showing parameter differences. Validate it with the current CloudFormation schema, target Region, account eligibility, Glue runtime and actual scripts before creating production resources.
