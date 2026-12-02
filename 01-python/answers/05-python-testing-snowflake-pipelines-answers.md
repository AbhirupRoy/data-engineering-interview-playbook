# Python Testing for Snowflake Pipelines — Detailed Answers

<a id="q-py-test-004"></a>

## Q-PY-TEST-004 — Integration-Test a Snowflake Pipeline Using Ephemeral, Isolated Environments

[Back to question](../questions/05-python-testing-snowflake-pipelines.md#q-py-test-004)

### 1. What this tests

Whether the candidate has operated a real integration suite, not just named one. Isolation, guaranteed cleanup, orphan handling, cost, and credential safety are the operational details that separate experience from a diagram.

### 2. What must be real

Fake what is external, slow, or nondeterministic: third-party APIs, the clock, random seeds. Do **not** fake the engine whose behavior you are relying on. A mocked cursor proves your code calls `execute` with a string; it cannot prove Snowflake accepts the SQL, that grants allow it, that `MERGE` resolves duplicates as you expect, or that `COPY` handles a malformed row. Keep business logic in pure functions that unit tests cover cheaply, and use a real Snowflake schema for SQL, grants, loading, and transaction behavior.

### 3. Isolation unit and naming

| Unit | Strengths | Costs |
|---|---|---|
| Schema per run | Cheap, fast to create and drop, easy to grant | Shares database-level objects and parameters |
| Database per run | Stronger isolation | More privileges needed; slower; more clutter |
| Clone of a seed schema | Realistic data and structure with little storage | Dependency, grant, and object-type behavior must be verified |

A schema per run in a dedicated CI database is a common balance. Names must be unique, recognizable, and safe in DDL: `CI_<PR token>_<8 hex>`, generated from restricted characters and validated with a strict pattern (never built from raw branch names). Parallel test workers each get their own schema, which removes the "two tests both create `TEST_SCHEMA`" collision.

### 4. Helpers and fixtures

The helper below generates safe names, validates the database identifier, creates and drops the schema in a `finally` block, refuses to manage anything not matching the CI naming pattern, and selects stale schemas for a janitor. The original version was run with `pytest` against a fake connection (7 tests passing); this revision adds database-identifier and timezone-validation tests that have not yet been rerun. It does not touch a real account.

~~~python
from __future__ import annotations

import re
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Iterator

CI_PREFIX = "CI"
_SAFE = re.compile(r"CI_[A-Z0-9]{1,12}_[A-F0-9]{8}")
_SAFE_DATABASE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]{0,254}")


def make_schema_name(ci_ref: str, run_id: str | None = None) -> str:
    """CI_<PR or branch token>_<8 hex>. Only characters we can safely put in DDL."""
    token = re.sub(r"[^A-Za-z0-9]", "", ci_ref).upper()[:12]
    if not token:
        raise ValueError("ci_ref must contain at least one alphanumeric character")
    suffix = (run_id or uuid.uuid4().hex)[:8].upper()
    name = f"{CI_PREFIX}_{token}_{suffix}"
    if not _SAFE.fullmatch(name):
        raise ValueError(f"unsafe schema name generated: {name}")
    return name


def is_ci_schema(name: str) -> bool:
    return bool(_SAFE.fullmatch(name))


@contextmanager
def ephemeral_schema(conn: Any, database: str, name: str) -> Iterator[str]:
    """Create an isolated schema and drop it even if the test body fails."""
    if not is_ci_schema(name):
        raise ValueError(f"refusing to manage non-CI schema: {name}")
    if not _SAFE_DATABASE.fullmatch(database):
        raise ValueError(f"unsafe CI database identifier: {database}")
    database = database.upper()
    cur = conn.cursor()
    try:
        cur.execute(f"CREATE SCHEMA {database}.{name} DATA_RETENTION_TIME_IN_DAYS = 0")
        cur.execute(f"USE SCHEMA {database}.{name}")
        yield f"{database}.{name}"
    finally:
        try:
            cur.execute(f"DROP SCHEMA IF EXISTS {database}.{name}")
        finally:
            cur.close()


def _aware_utc(value: datetime, label: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")
    return value.astimezone(timezone.utc)


def stale_ci_schemas(
    rows: Iterable[tuple[str, datetime]], now: datetime, max_age: timedelta
) -> list[str]:
    """Janitor selection: only CI-named schemas older than max_age."""
    now_utc = _aware_utc(now, "now")
    if max_age < timedelta(0):
        raise ValueError("max_age must be non-negative")

    stale = []
    for name, created in rows:
        if is_ci_schema(name) and now_utc - _aware_utc(created, "created") > max_age:
            stale.append(name)
    return sorted(stale)


JANITOR_SQL = (
    "SELECT schema_name, created "
    "FROM {database}.INFORMATION_SCHEMA.SCHEMATA WHERE schema_name LIKE 'CI\\\\_%'"
)
~~~

Tests (including "drops the schema even when the test body fails" and "the janitor never selects non-CI schemas"):

~~~python
from datetime import datetime, timedelta, timezone

import pytest

from ephemeral import ephemeral_schema, is_ci_schema, make_schema_name, stale_ci_schemas

UTC = timezone.utc


class Cur:
    def __init__(self, log): self.log, self.closed = log, False
    def execute(self, sql): self.log.append(sql)
    def close(self): self.closed = True


class Conn:
    def __init__(self): self.log = []
    def cursor(self): return Cur(self.log)


def test_names_are_unique_safe_and_recognizable():
    a, b = make_schema_name("PR-1234"), make_schema_name("PR-1234")
    assert a != b and a.startswith("CI_PR1234_") and is_ci_schema(a)
    assert make_schema_name("feature/Add Stuff!", "abcdef0123") == "CI_FEATUREADDST_ABCDEF01"


@pytest.mark.parametrize("bad", ["PROD", "CI_X; DROP SCHEMA PROD", "ci_pr1_abcdef01", "CI__ABCDEF01"])
def test_non_ci_names_are_rejected(bad):
    assert not is_ci_schema(bad)
    with pytest.raises(ValueError):
        with ephemeral_schema(Conn(), "CI_DB", bad):
            pass


def test_database_identifier_is_validated_before_ddl():
    conn, name = Conn(), make_schema_name("PR7", "00000001")
    with pytest.raises(ValueError):
        with ephemeral_schema(conn, "CI_DB; DROP SCHEMA PROD", name):
            pass
    assert conn.log == []


def test_schema_is_dropped_even_when_test_body_fails():
    conn, name = Conn(), make_schema_name("PR7", "00000001")
    with pytest.raises(AssertionError):
        with ephemeral_schema(conn, "CI_DB", name):
            assert 1 == 2
    assert conn.log[0].startswith("CREATE SCHEMA CI_DB.CI_PR7_00000001")
    assert conn.log[-1] == "DROP SCHEMA IF EXISTS CI_DB.CI_PR7_00000001"


def test_janitor_only_selects_old_ci_schemas():
    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    rows = [
        ("CI_PR1_AAAAAAAA", now - timedelta(hours=30)),   # orphan from a killed runner
        ("CI_PR2_BBBBBBBB", now - timedelta(hours=1)),    # probably still running
        ("PUBLIC", now - timedelta(days=900)),            # never touch
        ("CI_X; DROP", now - timedelta(days=5)),          # not our naming pattern
    ]
    assert stale_ci_schemas(rows, now, timedelta(hours=24)) == ["CI_PR1_AAAAAAAA"]


def test_janitor_rejects_naive_timestamps():
    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="created must be timezone-aware"):
        stale_ci_schemas(
            [("CI_PR1_AAAAAAAA", datetime(2026, 11, 27, 0, 0))],
            now,
            timedelta(hours=24),
        )
~~~

Illustrative `conftest.py` for a real account (not executed against Snowflake):

~~~python
import os
import pytest
import snowflake.connector
from ephemeral import ephemeral_schema, make_schema_name

@pytest.fixture(scope="session")
def conn():
    c = snowflake.connector.connect(
        account=os.environ["SF_ACCOUNT"],
        user=os.environ["SF_CI_USER"],
        private_key_file=os.environ["SF_CI_KEY_PATH"],
        role="CI_ROLE",
        warehouse="CI_XS_WH",
        database="CI_DB",
        session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": 300,
                            "QUERY_TAG": '{"app":"ci"}'},
    )
    yield c
    c.close()

@pytest.fixture(scope="session")
def schema(conn):
    name = make_schema_name(os.environ.get("CI_REF", "local"))
    with ephemeral_schema(conn, "CI_DB", name) as qualified:
        yield qualified          # teardown runs even if tests fail
~~~

Scope: create the schema once per session (or worker), reset tables per test with fixtures that truncate and reseed small deterministic data. Creating a schema per test is slow and rarely needed.

### 5. Orphans and the janitor

Teardown does not run if the runner is killed (cancelled workflow, out-of-memory, lost host). Orphaned schemas then accumulate storage and clutter. A scheduled **janitor** job drops CI schemas older than a threshold. Guard rails:

- Match only the CI naming pattern (the code above uses a strict regular expression and ignores everything else).
- Run the janitor with a role that can access only the CI database, so a bug cannot touch production.
- Select by creation time with a margin longer than the longest legitimate run, so it does not drop a live run's schema.
- Log what it drops and alert on unexpected counts.

The schema creation above also sets zero Time Travel retention for these throwaway schemas to avoid keeping dropped test data; check that this is permitted for your edition and object type.

### 6. Cost control

- Smallest warehouse that meets test needs, with a short auto-suspend.
- Small, deterministic seed data; avoid scanning large shared tables.
- A statement timeout in the session so a runaway query cannot spend credits.
- Cancel superseded runs when a new commit arrives on the same pull request; limit concurrent integration jobs.
- Skip integration tests for documentation-only changes.
- Review spend by query tag (`ci`) regularly. Resource monitors are an account administration matter: request one from the platform team rather than assuming it exists.

### 7. Credentials and forks

A CI service user with key-pair authentication, a role limited to the CI database, and the key in the CI secret store. Pull requests from forks should not receive secrets, since a malicious change could print them. Run unit tests for every pull request; run integration tests only for trusted branches, or after a maintainer approves the run. Short-lived credentials or workload identity are preferable where the platform supports them.

### 8. Scenario matrix beyond the happy path

| Scenario | Setup | Assertion |
|---|---|---|
| Idempotent rerun | Run the same batch twice | Target identical after run 2; no duplicate business keys |
| Duplicate source rows | Two rows for one key, different versions | One target row, from the higher version |
| Tie on version | Same key and version | Deterministic winner or a contract violation, not input-order dependence |
| NULL keys | Row with NULL business key | Quarantined or rejected per policy, never merged |
| Late or out-of-order event | Older version arrives after newer | Newer value retained |
| Delete handling | Delete event, then an older update | Row stays deleted (tombstone or version retained) |
| Schema drift: new column | Source adds a column | Behavior matches policy (ignored, quarantined, or evolved) |
| Schema drift: missing column | Source drops a required column | Batch fails clearly before partial writes |
| Empty input | Zero rows | No error, no destructive overwrite, status recorded |
| Partial failure and resume | Inject a failure after N statements, then rerun | Recovery completes without duplicates; state reflects what committed |
| Malformed row | One bad row among valid ones | Behavior matches the `ON_ERROR` policy; counts reconcile |

### 9. Failure injection

Wrap the warehouse adapter in a test double that delegates to the real implementation but raises after a chosen number of calls, or after the Snowflake statement succeeds but before the audit write returns. Assert: the retry does not duplicate rows, the recovery path reads commit evidence (see [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001)), and the final state is correct.

### 10. Flakiness

Causes and fixes: unordered result sets (use `ORDER BY` or compare sets), dependence on wall-clock time (inject a clock, see [Q-PY-TIME-001](../questions/04-python-time-and-incremental-logic.md#q-py-time-001)), shared mutable tables (unique schemas), eventual visibility of usage views (do not assert on them immediately; `ACCOUNT_USAGE` can lag), asserting on query IDs or timings, and concurrent runs writing the same table without a deterministic key.

### 11. Reporting skipped suites

When credentials are absent, mark the suite skipped with an explicit reason and surface it in the CI summary. Never report a skipped integration suite as passed.

### Follow-up answers

1. Real Snowflake should validate SQL syntax/semantics, grants, COPY/MERGE behavior, transactions, and connector interaction. External APIs, clock, randomness, and deterministic upstream payloads can be faked. A mocked cursor proves only the configured call, not that Snowflake executed or committed it.
2. A schema per run (or worker) in a dedicated CI database is usually the practical isolation unit. Generate a unique suffix and validate every identifier against a strict allow-list before DDL. A database-per-run or clone may be justified by isolation needs and account capabilities, but costs more.
3. Use a session-scoped connection and schema for a test worker, with per-test fixtures to reset/reseed tables. Put schema creation before yield and cleanup in a finally/context-manager path; function scope gives stronger isolation but more setup cost.
4. A killed runner can leave schemas, tables, stages, and data behind. A scheduled janitor should select only strict CI-named resources older than a safe margin, use a role restricted to the CI database, log every deletion, and never infer ownership from age alone.
5. Use a small warehouse with auto-suspend, small deterministic fixtures, statement timeouts, limited parallel CI jobs, cancellation of superseded runs, and query tags for cost attribution. Avoid large shared-table scans.
6. Use a dedicated least-privilege CI identity and store credentials in the CI secret manager; prefer short-lived credentials where available. Do not expose secrets to forked pull-request code. Run unit tests on forks and gate privileged integration runs to trusted/approved contexts.
7. Use the scenario matrix in section 8. It covers reruns, duplicate keys, version ties, NULL keys, late events, deletes, schema drift, empty input, partial failure/resume, and malformed rows. Each row specifies an expected assertion rather than a generic "test passes".
8. Inject failure after a chosen stage or after the target statement commits but before audit acknowledgement. Retry/reconcile using durable commit evidence and stable batch keys; assert that recovery finishes without duplicate business rows. See section 9.
9. Remove nondeterministic ordering, wall-clock dependencies, shared mutable schemas, assertions on query timing/IDs, immediate checks against eventually consistent usage views, and concurrent writes with unstable keys. Inject clocks, isolate schemas, and assert business outcomes.
10. Mark the suite as skipped with the missing-credential reason and surface that status in CI. Never report a skipped integration suite as passed.

### Challenge prompt answers

1. Both tests can overwrite or drop each other's objects and produce order-dependent failures. Use a unique schema per run/worker, or another isolated namespace, and ensure the generated name is safe.
2. Age alone can select a still-running schema or unrelated objects. Restrict matching to the strict CI naming pattern, use a dedicated CI-only role/database, choose a margin longer than legitimate runs, and log/alert on deletions.
3. Concurrent MERGE operations can race and make row counts timing-dependent, especially with duplicate source keys or non-deterministic winner selection. Serialize conflicting writes or define deterministic source deduplication and assert final business keys/values after all writers complete.

### 13. Evaluation signals

- **Weak:** "Mock the connector" and "add integration tests."
- **Competent:** A test schema, fixtures, and teardown.
- **Strong:** Unique ephemeral schemas, guaranteed teardown, a janitor with guard rails, cost controls, fork-safe credentials, and a scenario matrix.
- **Exceptional:** Failure injection around ambiguous commits, flakiness analysis, honest skip reporting, and cost attribution by query tag.

**Red flags:** shared mutable test schemas; calling a mocked test an integration test; secrets exposed to fork builds; an unrestricted janitor.

---

<a id="q-py-test-005"></a>

## Q-PY-TEST-005 — What a Coverage Target Does and Does Not Prove

[Back to question](../questions/05-python-testing-snowflake-pipelines.md#q-py-test-005)

### 1. What this tests

Whether the candidate understands that a coverage number measures *which code ran*, not *whether behavior was verified*. Generated tests often maximize executed lines with weak assertions, which makes this a useful check for blind acceptance of AI-written suites.

### 2. What was measured

The files below were run with `pytest-cov`. The weak test executes every line of `latest_per_key`:

~~~python
def latest_per_key(events):
    """Return one event per key: the one with the highest (seq, event_id)."""
    best = {}
    for event in events:
        key = event["key"]
        # BUG: on equal seq the *last one seen* wins, so the answer depends on input order.
        if key not in best or event["seq"] >= best[key]["seq"]:
            best[key] = event
    return list(best.values())
~~~

Measured results:

| Measurement | Result |
|---|---|
| Line coverage with the weak test | 7 of 7 statements (100%) |
| Branch coverage with the weak test | 91%: one branch never took the "condition false" path |
| Weak test after changing `>=` to `>` | Still passes (the mutant survives) |

Line coverage reports 100% because every line executed. Branch coverage is stricter and already flags a gap, but neither says whether the *answer* is right. The test asserts only `len(...) == 2`, which many wrong implementations satisfy (returning the first event, the last event, or any event per key).

### 3. The defect

On equal `seq`, the `>=` comparison makes the last-seen event win, so the result depends on input order. In SQL terms this is `ROW_NUMBER()` without a deterministic tiebreaker. The documented rule is "highest `(seq, event_id)`", so the corrected code compares that pair:

~~~python
def latest_per_key(events):
    """Return one event per key: the one with the highest (seq, event_id)."""
    best = {}
    for event in events:
        key = event["key"]
        rank = (event["seq"], event["event_id"])
        if key not in best or rank > (best[key]["seq"], best[key]["event_id"]):
            best[key] = event
    return list(best.values())
~~~

### 4. A property-based test

State a property that must hold for all inputs rather than one example: *the result must not depend on input order*.

~~~python
from hypothesis import given, strategies as st

from dedupe import latest_per_key

event = st.fixed_dictionaries(
    {"key": st.sampled_from("AB"), "seq": st.integers(0, 3), "event_id": st.text("xyz", min_size=1, max_size=2)}
)


@given(st.lists(event, min_size=1, max_size=8, unique_by=lambda e: e["event_id"]), st.randoms())
def test_result_does_not_depend_on_input_order(events, rnd):
    shuffled = list(events)
    rnd.shuffle(shuffled)
    key = lambda e: e["key"]
    assert sorted(latest_per_key(events), key=key) == sorted(latest_per_key(shuffled), key=key)
~~~

Run result: the property test **fails** on the buggy function (Hypothesis finds a pair of events with equal `seq` whose order changes the winner) and **passes** on the fixed one. Other useful properties here: idempotence (applying the function to its own output changes nothing), one output per distinct key, and every output is a member of the input.

### 5. Mutation testing

Mutation testing makes small changes to the code (flip `>=` to `>`, swap `and` and `or`, change a constant) and reruns the tests. A test suite that still passes after a mutation did not verify that behavior; the surviving mutant is the finding. Tools such as mutmut or Cosmic Ray automate this. It is slow (it reruns tests many times), so apply it to critical, stable modules or to changed code, not the whole repository on every commit. In this exercise the manual `>=` to `>` change is one mutant, and the weak suite fails to kill it.

### 6. Testing SQL and data logic

Line coverage does not measure SQL. Use small scenario datasets with exact expected outputs (see the scenario matrix in Q-PY-TEST-004), property-style checks on result sets (uniqueness, row-count conservation, no NULL keys), and runtime data-quality assertions in the pipeline itself: key uniqueness after load, row-count reconciliation, freshness, referential checks on loaded data, and rejects-within-threshold. Runtime checks protect production data; tests protect code changes.

### 7. Spotting implementation-mirroring tests

Signs of a generated suite that asserts the implementation: assertions that restate the code's own calculation, mocks that verify call sequences but not outcomes, no negative or tie cases, assertions on length or truthiness only, and tests that were green on the first run for code the candidate cannot explain. A practical check: apply a few deliberate mutations and see whether any test fails.

### 8. Responding to a coverage mandate

Take the intent seriously and improve the measure:
- Use coverage to find *untested* code, not to certify tested code.
- Prefer **branch** coverage for critical modules.
- Require coverage on changed lines (diff coverage), which targets new risk without gaming an old number.
- Add mutation testing or property tests for modules where wrong answers are costly.
- Report assertion quality (negative cases, ties, boundaries) in review.

A threshold is a useful floor that catches neglected code. It is a poor ceiling and a poor proxy for correctness.

### Follow-up answers

1. Line coverage measures which executable lines ran. Branch coverage measures which decision outcomes ran. The conditional has multiple outcomes, so branch coverage can expose a path not exercised by the supplied test; neither measure proves the selected event is correct.
2. Yes. The test only checks that two keys are returned, so changing the comparison operator does not change that count. It demonstrates that the assertion does not verify the winner for a tie.
3. Mutation testing deliberately changes code (for example, flips an operator) and reruns tests. A surviving mutant indicates the suite did not detect that behavioral change. It costs runtime and is best targeted at important, stable logic or changed code.
4. A useful property is that the selected winner for each key is independent of input order when the ranking rule is total and deterministic. The property test in section 4 shuffles the input and compares winners; it fails for the last-seen tie behavior and passes when the documented (seq, event_id) ordering is used.
5. Use small scenario datasets with exact expected outputs and property-style invariants such as uniqueness, row-count reconciliation, and deterministic tie handling. SQL needs engine-level integration tests as well as Python-side checks.
6. Runtime checks include key uniqueness after load, row-count reconciliation, freshness, referential checks, and reject-rate thresholds. These protect production data; unit tests validate code behavior.
7. Look for assertions that merely repeat implementation calculations, mocks that verify calls without outcomes, missing negative/tie/boundary cases, length/truthiness-only assertions, and tests that authors cannot explain. Apply deliberate mutations to see whether the suite detects wrong behavior.
8. Treat 90% as a coverage floor and diagnostic, not a correctness certificate. Ask which critical behaviors and branches remain untested, use changed-line/branch coverage where useful, and add property or mutation tests for high-risk logic.

### Challenge prompt answers

1. Returning the first event per key, the last event per key, or any arbitrary event per key can all produce two rows and pass the length assertion while selecting the wrong values.
2. Coverage can rise while assertions remain weak, edge cases remain absent, and tests mirror implementation rather than business behavior. More lines executed do not guarantee correct outcomes or representative scenarios.
3. A threshold is useful as a minimum guard against untested code, especially on changed lines or critical modules. It should be paired with meaningful assertions, branch/property tests, and targeted mutation testing rather than treated as the quality target itself.

### 10. Evaluation signals

- **Weak:** "90% coverage means it's well tested."
- **Competent:** Knows line versus branch coverage and that assertions matter.
- **Strong:** Demonstrates a surviving mutant, writes a property test, and separates test coverage from runtime data checks.
- **Exceptional:** Proposes a pragmatic quality policy (diff coverage, branch coverage on critical modules, targeted mutation testing) and can critique generated tests.

**Red flags:** treating coverage as proof of correctness; chasing the number with assertion-free tests; rejecting coverage entirely instead of using it correctly.

### 11. Interviewer calibration

Do not require a particular tool. Require the idea that coverage measures execution, a concrete demonstration of a weak test, and a stronger alternative.

The coverage figures, surviving-mutant result, and property-test outcomes above were produced by running the files shown with `pytest`, `pytest-cov`, and `hypothesis` on Python 3.12. The Snowflake fixture shown in Q-PY-TEST-004 is illustrative and was not run against an account.
