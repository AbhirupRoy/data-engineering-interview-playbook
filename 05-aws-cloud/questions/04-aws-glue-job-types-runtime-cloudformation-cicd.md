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

## 7. Interview grilling pack — CI/CD and CloudFormation claims

Ask for sequence, artifacts, evidence and personal contribution. Do not accept a service-name list as proof.

<a id="q-glue-cicd-001"></a>
### Q-GLUE-CICD-001 — Draw the pipeline you personally built

**Prompt:** You say you implemented CI/CD for 40 Glue jobs. Draw the exact flow from developer commit to production run. Name each stage, artifact and approval boundary.

**Follow-ups**
1. What triggers the pipeline? How do branch, tag, commit SHA and release version relate?
2. Which stages run tests, dependency checks, CloudFormation validation, deployment and data-quality checks?
3. How do you prove production runs the exact artifact tested in lower environments?

**Expected answer:** source trigger and promotion policy; build/test/package stages; immutable artifacts identified by commit and checksum; separate environment deployment/approval; post-deploy data validation; evidence of personal implementation ownership.

**Red flags:** “CodePipeline deploys it” with no stages; rebuilds different bytes per environment; edits production scripts manually; cannot identify artifact/run ID.

**Score 0–4:** 3+ requires coherent pipeline and artifact trace; 4 requires reproducibility and operational validation.

---

<a id="q-glue-cicd-002"></a>
### Q-GLUE-CICD-002 — CloudFormation updated the job, but the script did not change

**Prompt:** Deployment succeeds and the Glue job definition shows new configuration, but the run still executes old Python logic. Diagnose it.

**Follow-ups**
1. Does CloudFormation upload the file referenced by Command.ScriptLocation?
2. How do you prevent stale S3 artifacts or wrong environment prefixes?
3. How do you prove which script/dependencies a run used?

**Expected answer:** CloudFormation manages the Glue resource and ScriptLocation property; it does not build/upload script bytes. CI must publish code and dependencies first, then deploy a job definition referencing an immutable release path. A run manifest/log should identify release, commit, script URI, dependency versions/checksums, parameters and run ID. Avoid mutable latest/ paths as the only release identity.

**Red flags:** believes CloudFormation packages Python; uses shared mutable script keys; cannot map a run to a commit.

**Score 0–4:** distinguish infrastructure deployment from artifact delivery.

---

<a id="q-glue-cicd-003"></a>
### Q-GLUE-CICD-003 — Dependencies work locally but fail in Glue 6.1

**Prompt:** A package worked on a developer laptop and Glue 5.0. After moving to Glue 6.1, import errors or native-library failures occur. Explain investigation and prevention.

**Follow-ups**
1. What changed between Glue 5.0/5.1 and 6.1 in Python, Spark, Scala, Java and architecture?
2. How do you package/promote wheels, zip files and JARs? What does a platform-specific wheel tag mean?
3. Would you install latest packages from PyPI at every job start?

**Expected answer:** Glue 6.1 uses Python 3.14 and Spark 4.1.3; native wheels must match Python ABI and architecture. Validate transitive dependencies, classpaths and connector compatibility. Pin dependencies, build/test against target runtime, generate an inventory and promote identical artifacts. Check JAR compatibility with Spark/Scala/Java; test x86/arm64 if using Graviton.

**Red flags:** Python version is irrelevant; copies a venv built for another OS/runtime; upgrades everything to latest in production; assumes Scala 2.12 JAR compatibility with Scala 2.13.

**Score 0–4:** strong answer includes ABI, architecture and reproducible-build reasoning.

---

<a id="q-glue-cicd-004"></a>
### Q-GLUE-CICD-004 — Change set wants to replace a resource or broaden IAM

**Prompt:** A routine release unexpectedly proposes resource replacement or broad IAM policy changes. Deadline is near. What do you do?

**Follow-ups**
1. How do you inspect and validate the change set?
2. How do you separate Glue execution role from CI deployment role?
3. How do you handle secrets, KMS, S3 and cross-account access without AdministratorAccess?

**Expected answer:** stop and inspect template diff, logical/physical identity, replacement behavior and IAM delta. Validate impact on jobs, triggers, connections and data access. CI role deploys approved infrastructure; Glue execution role has least-privilege runtime access. Use OIDC/role assumption and secret references; require review for privilege expansion/destructive replacement.

**Red flags:** approves blindly; grants AdministratorAccess; confuses deployment/runtime roles; stores secrets in parameters/logs.

**Score 0–4:** change-set literacy and separation of duties.

---

<a id="q-glue-cicd-005"></a>
### Q-GLUE-CICD-005 — Stack rollback completed, but data is duplicated

**Prompt:** A Glue job writes part of a batch, advances its bookmark, then a downstream step fails. CloudFormation rolls back. The next run duplicates or misses data. Explain why and design recovery.

**Follow-ups**
1. Which state is managed by CloudFormation and which is outside its transaction boundary?
2. How do you identify incomplete batch and bookmark/checkpoint position?
3. How do you replay without double-publishing to S3 or Snowflake?

**Expected answer:** CloudFormation rollback is resource/configuration rollback, not a transaction across Glue state, S3, Snowflake, APIs and bookmarks/checkpoints. Identify run, release, batch, input manifest, output attempt and state history. Fence concurrent attempts; stage output; replay idempotently; deduplicate/merge by stable key or batch identity; reconcile; publish only after validation. Reset/rewind bookmark only through controlled backfill.

**Red flags:** “CloudFormation rollback undoes everything”; blind rerun; deletes shared prefix without proving ownership; no batch identity/reconciliation.

**Score 0–4:** critical senior correctness test.

---

<a id="q-glue-cicd-006"></a>
### Q-GLUE-CICD-006 — What did you test before promoting a Glue runtime?

**Prompt:** Your team upgrades 25 production jobs. What evidence is required before production?

**Follow-ups**
1. What is the test matrix across Glue/Python/Spark, connector, format, worker architecture and dependencies?
2. How do you test correctness/performance with representative data?
3. What if unit tests pass but production-scale skew, permissions or VPC connectivity fail?

**Expected answer:** compatibility matrix; pure unit tests; transformation tests with explicit schemas; integration tests on target Glue runtime; JDBC/network/security tests; representative volume/skew tests; schema/count/key/control-total assertions; failure/retry/replay tests; performance baseline; canary rollout. Unit tests alone do not prove managed-runtime compatibility.

**Red flags:** “It passed pytest”; local PySpark only; no target-runtime integration or recovery plan.

**Score 0–4:** tie tests to explicit release gates and operational risk.

---

<a id="q-glue-cicd-007"></a>
### Q-GLUE-CICD-007 — Environment configuration and drift

**Prompt:** DEV and PROD have different buckets, roles, connections, secrets and worker counts. A developer changed production manually in the console. How do you restore control safely?

**Follow-ups**
1. What belongs in parameters, mappings, dynamic references or separate stacks?
2. How do you detect drift and decide whether to import, revert or codify?
3. How do you ensure the same application artifact is promoted?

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
