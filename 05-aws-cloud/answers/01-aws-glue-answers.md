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

---

<a id="q-aws-glue-002"></a>
## Q-AWS-GLUE-002 — Design a Service-Agnostic PySpark Job That Can Move from Glue to EMR

[Back to question](../questions/01-aws-glue-interview-questions.md#q-aws-glue-002)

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
[Q-AWS-GLUE-003 — Candidate question](../questions/05-glue-vpc-eni-cleanup-iam-cloudformation.md#q-aws-glue-003) · [Detailed answer](05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md#q-aws-glue-003).
