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


---

<a id="q-py-fwk-002"></a>

## Q-PY-FWK-002 — Decide What Belongs in Configuration, What Belongs in Code, and When an Abstraction Is Not Worth Its Cost

[Back to question](../questions/03-python-framework-engineering.md#q-py-fwk-002)

### 1. What this tests

Judgment about where complexity should live. Anyone can generate a factory and a base class; the signal is whether the candidate can explain what an abstraction buys, what it costs, and when to say no. This is especially useful for candidates whose designs look like AI output: layered, generic, and unmotivated.

### 2. When configuration becomes a programming language

Configuration is the right home for facts that change often and are the same shape every time: which entities to load, their source and target, business keys, schedule, load mode, watermark column, and validation thresholds.

Warning signs that YAML has become a poor language:
- conditionals, loops, or expressions (`condition: "amount > 100"`),
- string templating that builds SQL or paths,
- fields whose meaning depends on the order of other fields,
- a `python_expression`, `sql`, or `script` field.

Costs: errors surface at runtime instead of review; there is no debugger, type checker, or unit test for logic written in strings; behavior is versioned with data instead of code; and executable fields create a security boundary problem (an author of config can run code or SQL). The framework author now maintains an undocumented language.

### 3. What goes where

| In metadata (what) | In code (how) |
|---|---|
| Entities, sources, targets | Source adapters and connectors |
| Business keys, load mode, watermark column | Merge and deduplication logic |
| Schedules and thresholds | Transformations that need logic |
| Name of an approved transform | The transform itself, registered, reviewed, and tested |

**Extension point instead of an expression field:** metadata names a transform that exists in a registry of reviewed code; it never carries code. The example below validates configuration with a strict schema (unknown keys are rejected), checks cross-field rules, and resolves transform names only against a registry. It ran with `pytest` (8 tests):

~~~python
from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Any, Callable, Mapping

LOAD_MODES = frozenset({"full", "incremental"})
TRANSFORMS: dict[str, Callable[[list[dict]], list[dict]]] = {}


def register_transform(name: str):
    """Extension point: behavior is code that is reviewed, versioned and tested."""
    def decorator(fn):
        if name in TRANSFORMS:
            raise ValueError(f"duplicate transform: {name}")
        TRANSFORMS[name] = fn
        return fn
    return decorator


@dataclass(frozen=True)
class EntityConfig:
    """Metadata says WHAT to load. It carries no expressions, no SQL, no code."""

    name: str
    source: str
    target: str
    keys: tuple[str, ...]
    load_mode: str
    watermark_column: str | None = None
    transform: str | None = None

    def __post_init__(self) -> None:
        if self.load_mode not in LOAD_MODES:
            raise ValueError(f"load_mode must be one of {sorted(LOAD_MODES)}")
        if not self.keys:
            raise ValueError("at least one business key is required")
        if self.load_mode == "incremental" and not self.watermark_column:
            raise ValueError("incremental loads need a watermark_column")
        if self.transform is not None and self.transform not in TRANSFORMS:
            raise ValueError(f"unknown transform: {self.transform!r}")

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "EntityConfig":
        known = {f.name for f in fields(cls)}
        unknown = set(raw) - known
        if unknown:  # unknown keys fail loudly; they are never silently ignored
            raise ValueError(f"unknown config keys: {sorted(unknown)}")
        data = dict(raw)
        data["keys"] = tuple(data.get("keys", ()))
        return cls(**data)
~~~

Tests include rejecting `python_expression` and `sql` keys, unknown transforms, a missing watermark on incremental loads, and duplicate registrations:

~~~python
import pytest

from framework import EntityConfig, TRANSFORMS, register_transform


@register_transform("trim_names")
def trim_names(rows):
    return [{**r, "name": r["name"].strip()} for r in rows]


GOOD = {"name": "customer", "source": "crm.customer", "target": "SALES.CUSTOMER",
        "keys": ["customer_id"], "load_mode": "incremental", "watermark_column": "updated_at",
        "transform": "trim_names"}


def test_valid_config_loads_and_transform_resolves_to_registered_code():
    cfg = EntityConfig.from_mapping(GOOD)
    assert cfg.keys == ("customer_id",)
    assert TRANSFORMS[cfg.transform]([{"name": " Asha "}]) == [{"name": "Asha"}]


@pytest.mark.parametrize("patch, message", [
    ({"load_mode": "sometimes"}, "load_mode"),
    ({"watermark_column": None}, "watermark_column"),
    ({"keys": []}, "business key"),
    ({"transform": "drop_everything"}, "unknown transform"),
    ({"python_expression": "__import__('os').system('x')"}, "unknown config keys"),
    ({"sql": "DELETE FROM t"}, "unknown config keys"),
])
def test_invalid_or_code_carrying_config_is_rejected(patch, message):
    with pytest.raises(ValueError, match=message):
        EntityConfig.from_mapping({**GOOD, **patch})


def test_duplicate_transform_names_are_rejected():
    with pytest.raises(ValueError):
        register_transform("trim_names")(lambda rows: rows)
~~~

Better YAML and a response to the `condition:` request:

~~~yaml
# Metadata says what; it contains no logic.
entities:
  - name: customer
    source: crm.customer
    target: SALES.CUSTOMER
    keys: [customer_id]
    load_mode: incremental
    watermark_column: updated_at
    transform: trim_names        # resolved against registered, tested code
~~~

Answer to the request: "A filter is behavior. Add a registered `high_value_eu` transform, or a named, reviewed rule, with tests, and reference it by name." Offer a short path for the team to add that code themselves.

### 4. Validate and plan

Validate configuration against a versioned schema in CI; fail on unknown keys; support a dry-run or plan output that shows exactly what a run would do (entities, targets, keys, mode); lint cross-field rules; and record the configuration schema version in run metadata so older configurations remain interpretable.

### 5. Should you wrap the Snowflake connector?

A thin wrapper is usually worth it, because some concerns are cross-cutting and easy to get wrong in many places:

| Wrapper owns | Wrapper must not hide |
|---|---|
| Authentication and connection lifecycle | The SQL that runs |
| Query tags and run context | Transaction boundaries |
| Timeouts | Which statements are idempotent |
| Retry classification and error mapping | Result sizes and fetch strategy |
| Logging and redaction | Identifier validation rules (it enforces them but they remain visible) |

A fourteen-method wrapper with `upsert()` and `smart_load()` that generates SQL from dictionaries hides the thing reviewers most need to read, makes `MERGE` semantics and ordering rules invisible, and tends to leak (callers eventually need an escape hatch, which defeats the abstraction). See [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001) for a thin example.

### 6. The test an abstraction must pass

Accept an abstraction when at least one of these is true, and can be shown:

1. **A second implementation exists today**, not hypothetically.
2. **A test seam is needed**: it lets you replace slow or external behavior in tests with a fake.
3. **A repeated, error-prone concern** is centralized (retries, tagging, redaction).
4. **A stable contract with consumers** requires a boundary (versioned public API).

If none applies, prefer a plain function. Duplication of two or three similar pieces is often cheaper than a base class that must accommodate all of them; abstract after the pattern is clear, not before.

### 7. Smells of an over-abstracted, generated design

- An abstract base class with one subclass.
- A factory that returns exactly one type.
- Configuration options that have only one value in use.
- Names like `Manager`, `Handler`, `Processor`, `Helper` with no precise responsibility.
- Deep inheritance to share a few lines.
- Functions with many boolean flags that switch behavior.
- Layers that pass arguments through unchanged.

In review, ask for the concrete case each layer serves. If the author (or the assistant) cannot name a second implementation, a test seam, or a repeated defect it prevents, inline or delete it. "Can you show me the change that this abstraction makes easier?" is a fair and fast test.

### 8. Choosing an extension mechanism

| Mechanism | Strengths | Weaknesses |
|---|---|---|
| Registered plugins (entry points or a registry) | Third parties add behavior without editing the framework; metadata can name them | Needs a documented, versioned plugin contract |
| Inheritance | Reuses shared behavior | Tight coupling and fragile base classes |
| Structural protocols (see [Q-PY-ADV-004](../questions/02-python-duck-typing.md#q-py-adv-004)) | No shared base; checkable by type checkers; contract tests verify | Runtime does not enforce them without tests |

Common choice: protocols for the contract, a registry for discovery, contract tests for every implementation.

### 9. Retiring options

Emit telemetry about which configuration keys and extension points are used. Mark unused options deprecated with a removal date, warn at validation time, migrate known users, then remove. Removing is part of design: every option is a promise and a support cost.

### 10. Follow-up answers (summary)

1. Config answers *what*; code answers *how*. YAML turns into a language when it gains expressions, templating, or order-dependent fields.
2. Entities, keys, modes, thresholds in metadata; logic in registered code.
3. Versioned schema, unknown keys rejected, cross-field rules, dry run.
4. Yes, a thin wrapper for lifecycle, tagging, timeouts, retry mapping, and logging; do not hide SQL.
5. Section 6.
6. Section 7.
7. Section 8.
8. Section 9.

**Challenge prompts**
- Decline the expression and offer a registered, tested transform instead.
- Reviewers lose sight of the exact `MERGE`, its ordering and tie rules, and cannot reason about idempotency.
- Not automatically. Compare duplication cost with the coupling cost of a base class; a shared helper function or a protocol with two implementations is often enough.

### 11. Evaluation signals

- **Weak:** "Make everything configurable" or "make everything a class."
- **Competent:** Separates config from code and validates configuration.
- **Strong:** Uses a plugin registry, a thin wrapper, and a stated test for abstractions; rejects executable configuration.
- **Exceptional:** Explains the maintenance and security costs of each option, plans retirement, and reviews generated architecture critically.

**Red flags:** `eval` or SQL strings in config; factories with one product; wrappers that hide transaction and SQL semantics; adding options to avoid a design conversation.

### 12. Interviewer calibration

There is no single right split. Accept different boundaries when the candidate states the criteria used and can describe a concrete failure the boundary prevents. The code above is illustrative and ran as unit tests only; it is not a complete framework.
