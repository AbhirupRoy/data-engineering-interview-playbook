# Python Framework Engineering — Detailed Answers

<a id="q-py-fwk-001"></a>

## Q-PY-FWK-001 — Design, Test, and Operate a Reusable Python Data Engineering Framework

[Back to question](../questions/03-python-framework-engineering.md#q-py-fwk-001)

### 1. What this tests

Look for clear boundaries, reproducible builds, explicit contracts, bounded resource use, recoverable side effects, and tests whose guarantees are understood. Do not require one fashionable library or one folder layout; require a reasoned choice.

### 2. Project structure and setup

One reasonable layout:

~~~text
data-framework/
├── pyproject.toml
├── README.md
├── src/data_framework/
│   ├── cli/ config/ metadata/ orchestration/
│   ├── contracts/ sources/ storage/ snowflake/
│   ├── validation/ audit/ observability/
│   └── exceptions.py
├── tests/
│   ├── unit/ contract/ integration/ fixtures/
├── docs/
└── .github/workflows/
~~~

The src layout helps tests import the installed package rather than accidentally importing a same-named repository-root package. CI must still build and install the distribution into a clean environment.

Illustrative project metadata:

~~~toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "data-framework"
version = "0.1.0"
requires-python = ">=3.11,<3.13"
dependencies = [
  "snowflake-connector-python>=3.12,<5",
  "boto3>=1.35,<2",
]

[project.optional-dependencies]
dev = ["pytest>=8,<9", "pytest-cov>=5,<7", "ruff>=0.9,<1"]

[tool.pytest.ini_options]
testpaths = ["tests"]
addopts = "-ra"

[tool.ruff]
line-length = 100
~~~

These ranges are illustrative, not a compatibility recommendation. Select versions through testing and security policy. Project metadata declares allowed dependency ranges; a lockfile records a concrete resolution. A virtual environment isolates dependencies but does not replace packaging or artifact testing.

### 3. Separate orchestration from infrastructure

Avoid one class that parses metadata, opens connections, generates SQL, transforms records, writes audit, and retries failures.

A useful dependency direction is:

**CLI/scheduler → orchestration use case → interfaces → Snowflake, S3, and source adapters**

The orchestration layer coordinates a run; it should not know connector-specific cursor details. An adapter owns connection/cursor lifecycle and translates connector errors into framework-level categories.

~~~python
from typing import Protocol

class Warehouse(Protocol):
    def apply_batch(self, batch_id: str) -> int: ...

class LoadCustomerBatch:
    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def execute(self, batch_id: str) -> int:
        if not batch_id:
            raise ValueError("batch_id is required")
        return self._warehouse.apply_batch(batch_id)
~~~

A fake can test the use case:

~~~python
class FakeWarehouse:
    def __init__(self) -> None:
        self.applied: list[str] = []

    def apply_batch(self, batch_id: str) -> int:
        self.applied.append(batch_id)
        return 3

def test_load_customer_batch_delegates():
    warehouse = FakeWarehouse()
    service = LoadCustomerBatch(warehouse)
    assert service.execute("batch-42") == 3
    assert warehouse.applied == ["batch-42"]
~~~

This proves validation and delegation. It does not prove Snowflake accepts the SQL, the role has privileges, transaction behavior is correct, or three real rows committed. Use abstractions where they create a meaningful seam, not layers of empty wrappers.

### 4. Metadata is configuration, not an unrestricted programming language

Metadata may describe approved source references, entities, watermark columns, key mappings, file formats, target mappings, load modes, and validation rules. Validate it against a versioned schema before execution.

Do not allow arbitrary Python expressions, shell commands, unrestricted SQL, or credential strings. Bind data values. SQL identifiers need separate validation/quoting because ordinary bind variables represent values, not table or column identifiers. Resolve secrets through approved secret management and grant the runtime identity only required privileges.

### 5. Dependency conflicts and reproducible delivery

Suppose framework v8 requires library-x version 4 or later while an application pins version 2. Do not randomly downgrade packages until imports work.

1. Reproduce in a clean environment with the deployment Python version.
2. Capture direct and transitive dependency paths and exact versions.
3. Identify which consumer needs the older API and inspect compatibility notes.
4. Decide whether to adjust framework constraints, provide a compatible extra, isolate the integration in another process, or declare the combination unsupported.
5. Update metadata and lockfile intentionally; review the resolution diff.
6. Run unit, contract, integration, and representative consumer tests.
7. Build the wheel and test that artifact in a clean environment.

pip check detects declared metadata conflicts; it does not prove runtime API or native-library compatibility. pip freeze is not a substitute for intentional declarations and a reviewed resolution. Do not repair production with ad hoc package installs.

### 6. Choose and bound concurrency

Blocking database/HTTP I/O may suit a bounded thread pool. Asyncio is useful for many nonblocking operations when clients genuinely support async. Processes may help CPU-heavy pure-Python work but add serialization, memory, startup, and IPC costs. Native libraries may release the GIL for selected operations; benchmark the actual workload.

If an entity spends 25 seconds waiting for a Snowflake query and 0.2 seconds in Python, threads can overlap waiting. If it spends 25 seconds in pure-Python transformation, threads may not provide CPU parallelism in conventional GIL-enabled CPython.

Bound worker count, in-flight tasks, connections per service, API rate, Snowflake concurrency, object-storage requests, and target writer sessions/batch size. Do not submit 100,000 futures at once. Use backpressure when the sink is slower than extraction. Measure throughput, latency, queue depth, memory, throttling, and downstream health. Completion order is not guaranteed; concurrent writes need deterministic keys and replay-safe semantics.

### 7. Retry policy and failure classification

| Failure | Typical policy |
|---|---|
| Temporary network disconnect/service unavailable | Bounded retry |
| Throttling/rate limit | Retry using service guidance and backoff |
| Query timeout | Diagnose; retry only if safe and within deadline |
| SQL syntax/invalid object | Do not retry unchanged |
| Permission denied | Do not blindly retry |
| Invalid metadata/schema contract | Fail fast or quarantine |
| Ambiguous write timeout | Reconcile commit state before replay |

Use connect/read/query timeouts, maximum attempts, overall deadlines, exponential backoff, and jitter. Jitter prevents many workers retrying simultaneously after a shared outage. A timeout does not prove a write failed: it may have committed before the response was lost. Pair retry with stable batch IDs, deterministic target keys, durable commit evidence, and reconciliation.

### 8. Structured logs, metrics, and trace context

Include run_id, batch_id, entity_id, application/team, environment, framework version, stage, operation, attempt, status, duration, record counts, safe error class/code, and query ID where available.

A run ID identifies a framework execution; an entity ID identifies work; a correlation ID connects related events; trace/span IDs describe causal timing across services. They are related but not interchangeable.

Use context propagation deliberately under threads and asyncio (for example, contextvars with logging integration). Across process or queue boundaries, serialize context explicitly. Never use a mutable module-global current-run ID: concurrent jobs can overwrite it. Emit metrics for rates, retries, throughput, latency, queue depth, freshness, and rejects. Sanitize secrets and sensitive payloads.

### 9. Unit tests and what mocks prove

Unit-test metadata validation, identifier allow-listing, SQL generation, watermark comparison, deterministic deduplication, retry classification, state transitions, error translation, cleanup, and secret redaction.

A fake can prove that orchestration calls apply_batch with the expected ID and handles its return value. A mock returning True cannot prove SQL validity or Snowflake commit behavior. Over-mocking connector internals can make tests mirror implementation rather than verify a contract.

### 10. Integration-test the real boundary

Use the real connector and controlled test Snowflake database/schema/role plus a dedicated object-storage prefix or bucket. Do not depend on production data or shared mutable tables.

Test lifecycle:
1. Generate a unique run ID and isolated schema/prefix.
2. Provision minimum objects and privileges.
3. Upload deterministic input with two valid records and, if testing rejects, one malformed record.
4. Run the real framework path through discovery, load, staging, validation, target application, and audit.
5. Assert exact target keys/values, accepted/rejected counts, batch state, and reconciliation.
6. Replay the same batch and assert no duplicate business rows.
7. Inject a failure after target commit but before external audit acknowledgement and verify recovery.
8. Clean only resources owned by this test, even when assertions fail.

For two valid rows, the target must contain exactly those two business keys once. Audit records counts and final state. If COPY uses CONTINUE, assert rejected-row behavior; do not assume all-or-nothing semantics. Use unique namespaces, deterministic fixtures, timeouts, and try/finally cleanup. A local substitute cannot prove Snowflake-specific SQL, grants, COPY, or transaction semantics.

### 11. CI should test the deliverable

A useful pipeline: lint and static checks; create a clean supported Python environment; install from the committed lockfile in locked mode; run unit and contract tests; build wheel/sdist; install the wheel into a fresh environment; run import/CLI smoke tests; run integration tests when controlled resources are available; publish immutable artifact metadata and results.

Report skipped integration suites honestly; do not label them passed because credentials were unavailable.

### 12. Versioning for many consumers

Collect consumer telemetry: framework version, application/team, environment, job frequency, and last successful use. Emit deprecation warnings with target version/date, publish migration guidance, test representative consumers, and provide a support window. Move to deployment blocking only after measuring adoption and contacting remaining owners. Runtime blocking may follow a published retirement date and exception process.

### 13. Review the supplied code

The example has multiple defects:
- It creates the connection internally, complicating tests and lifecycle management.
- It never closes the connection or cursor.
- It interpolates an identifier without validation.
- Overwrite may destructively replace data and may not match recovery requirements.
- It assumes the DataFrame writer and separately opened connector connection share a transaction; that assumption is unsafe.
- Audit has no run/batch/entity identity, counts, query IDs, or timing.
- The exception is swallowed, so the caller may report success.
- Logging lacks traceback and actionable context.
- There is no staging, validation, deduplication, idempotency, or reconciliation.
- Target commit can succeed while audit fails.

Separate orchestration from adapters, inject warehouse/storage interfaces, validate metadata, stage by run, apply deterministic target changes, record durable commit evidence, and propagate typed failures after safe logging. Exact transaction behavior depends on connector and writer path; do not imply two independent clients share one transaction.

### 14. Evaluation signals

- **Weak:** Generic folder structure, catch-all exception handling, unbounded threads, mocks for everything, and “add integration tests.”
- **Competent:** Packaging, virtual environments, dependency injection, bounded concurrency, retries, and pytest.
- **Strong:** Artifact testing, lockfile semantics, replay-safe boundaries, context propagation, test isolation, and understanding mock limitations.
- **Exceptional:** Explicit contracts and failure-state recovery, measured concurrency, ambiguous-commit tests, consumer compatibility, and independent verification of generated code.

**Red flags:** confusing project metadata with a lockfile; assuming src layout or mocks prove correctness; retrying every exception; treating timeout as proof of failed write; calling a mocked test an integration test; reporting skipped CI suites as passed.

### 15. Interviewer calibration

Accept different layouts and tools when trade-offs are explained. The signal is not whether the candidate names Protocol, pytest, uv, or ThreadPoolExecutor; it is whether they explain the boundary each supports, the guarantee it provides, and the failure it does not solve.
