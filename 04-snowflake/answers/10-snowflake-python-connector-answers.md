# Snowflake Python Connector Integration — Detailed Answers

<a id="q-sf-pyconn-001"></a>

## Q-SF-PYCONN-001 — Build a Secure, Reliable Python Connector Integration

[Back to question](../questions/10-snowflake-python-connector.md#q-sf-pyconn-001)

### 1. What this tests

Whether the candidate treats the connector as a boundary with real failure modes rather than a convenience library. Look for: key-based authentication, per-worker connections, bound values with allow-listed identifiers, bounded memory, a correct reading of timeouts, and a retry policy that cannot duplicate writes. Every line of the supplied scenario code has a defect; a candidate should find security first, then correctness, then performance.

### 2. Defects in the scenario code

| Code | Problem |
|---|---|
| `password=...` for a service | Snowflake is phasing out passwords for service users; credentials in environment variables leak easily |
| Module-level connection never closed | Leaks sessions; no lifecycle owner; shared mutable session state |
| `f"INSERT INTO {table} VALUES ('{name}')"` | SQL injection through both the identifier and the value; `O'Brien` breaks it |
| `INSERT` per call | Row-by-row writes are slow and not batched |
| `fetchall()` into a DataFrame | Unbounded memory; type conversions applied silently |
| `@retry` on every exception | Retries syntax and permission errors; may repeat a `MERGE` that already committed |
| No query tag or query ID logging | Cost and incidents cannot be attributed |

### 3. Authentication and secrets

Use an authentication method that needs no interactive person and no shared password:

- **Key-pair authentication** for a service user: the private key is passed to the connector (`private_key`, or `private_key_file` with `private_key_file_pwd`). Snowflake supports a second public key on the user so keys can be rotated without downtime.
- **OAuth** or **workload identity federation** (the connector exposes a workload-identity authenticator) where the platform supports it; programmatic access tokens are another non-password option for some use cases.
- Keep the private key in a secret manager and inject it at runtime; never in the repository or image.
- Run as a dedicated role with least privilege; never `ACCOUNTADMIN` for routine work.

Snowflake has published a timeline for deprecating single-factor passwords, including blocking passwords for service users (user type `SERVICE`). Confirm your account's enforcement dates in the [current documentation](https://docs.snowflake.com/en/user-guide/security-mfa-rollout), because they are rolled out in phases.

### 4. Connection and session lifecycle

- The connector reports thread-safety level 2: threads may share the module and connections, but they then share session state (current role, warehouse, query tag, open transaction). The simple, robust pattern is one connection per worker with a cursor per statement; if you share a connection, serialize anything that changes session state.
- Open late, close in `finally` or a context manager, and never at import time.
- Connection setup has latency, so reuse a worker's connection across many statements rather than connecting per call.
- Autocommit is on by default (the connector honors the `AUTOCOMMIT` parameter). For multi-statement atomic work use explicit `BEGIN` / `COMMIT` / `ROLLBACK`. DDL commits any open transaction, so a transaction containing DDL is not atomic.

### 5. Binding and identifiers

By default the connector uses `pyformat` binding (`%s` or `%(name)s`), applied on the client. Setting `paramstyle` to `qmark` (`?`) or `numeric` (`:1`) switches to server-side binding. Either way:

- **Values** are passed as parameters, never interpolated.
- **Identifiers** (database, schema, table, column names) cannot be bound as values. Validate each part against a strict pattern and an allow-list from metadata, and uppercase or quote deliberately.
- Config being "ours" is not a defense: configuration is edited by many teams, and a validation step makes the contract explicit and testable.

### 6. A thin client wrapper

The wrapper below owns lifecycle, tagging, identifier validation, streaming reads, and error classification. It does not hide SQL behind methods like `upsert()`. It takes the connect function as a parameter so tests can inject a fake. It is illustrative, not production-ready: it omits secret loading, timeouts configuration, metrics, and connection pooling.

~~~python
from __future__ import annotations

import json
import logging
import re
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Iterator, Sequence

from snowflake.connector import errors

log = logging.getLogger(__name__)
_IDENT_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_$]{0,254}")


def qualified_name(*parts: str, allowed: frozenset[str] | None = None) -> str:
    """Validate identifier parts; bind variables cannot carry identifiers."""
    cleaned = []
    for part in parts:
        if not _IDENT_PART.fullmatch(part):
            raise ValueError(f"invalid identifier part: {part!r}")
        cleaned.append(part.upper())
    name = ".".join(cleaned)
    if allowed is not None and name not in allowed:
        raise ValueError(f"object not in allow-list: {name}")
    return name


@dataclass(frozen=True)
class RunContext:
    app: str
    run_id: str
    batch_id: str

    def query_tag(self) -> str:
        # Keep it small and structured; QUERY_TAG is length-limited.
        return json.dumps(
            {"app": self.app, "run_id": self.run_id, "batch_id": self.batch_id},
            separators=(",", ":"),
        )


class Outcome(Enum):
    PERMANENT = "permanent"      # fix the code, data or privileges; do not retry unchanged
    TRANSIENT = "transient"      # retry is safe only if the operation is read-only or idempotent
    AMBIGUOUS = "ambiguous"      # a write may have committed; reconcile before any retry


def classify(exc: BaseException, *, is_write: bool) -> Outcome:
    if isinstance(exc, (errors.ProgrammingError, errors.IntegrityError, errors.DataError, ValueError)):
        return Outcome.PERMANENT
    if isinstance(exc, (errors.OperationalError, errors.InterfaceError, TimeoutError, ConnectionError)):
        return Outcome.AMBIGUOUS if is_write else Outcome.TRANSIENT
    return Outcome.PERMANENT  # unknown errors are not retried automatically


class SnowflakeClient:
    """Thin wrapper: owns lifecycle, tagging and error mapping. It does not hide SQL."""

    def __init__(self, connect: Callable[..., Any], ctx: RunContext) -> None:
        self._connect = connect
        self._ctx = ctx

    @contextmanager
    def session(self) -> Iterator[Any]:
        conn = self._connect(session_parameters={"QUERY_TAG": self._ctx.query_tag()})
        try:
            yield conn
        finally:
            conn.close()

    def iter_rows(
        self, conn: Any, sql: str, params: Sequence[Any] | None = None, batch_size: int = 10_000
    ) -> Iterator[tuple]:
        cur = conn.cursor()
        try:
            cur.execute(sql, params)
            log.info("query_started", extra={"query_id": cur.sfqid, "run_id": self._ctx.run_id})
            while True:
                rows = cur.fetchmany(batch_size)
                if not rows:
                    return
                yield from rows
        finally:
            cur.close()

    def submit(self, conn: Any, sql: str, params: Sequence[Any] | None = None) -> str:
        """Submit without waiting; the query ID is available before completion."""
        cur = conn.cursor()
        try:
            cur.execute_async(sql, params)
            return cur.sfqid
        finally:
            cur.close()


RECONCILE_SQL = """
SELECT query_id, execution_status, error_code
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(
       END_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP()),
       RESULT_LIMIT => 1000))
WHERE query_tag = %s AND query_type = 'MERGE'
ORDER BY start_time DESC
"""


def find_statements_by_tag(client: SnowflakeClient, conn: Any, tag: str) -> list[tuple]:
    """Find what actually ran when the response (and so the query ID) was lost."""
    return list(client.iter_rows(conn, RECONCILE_SQL, (tag,)))
~~~

Notes on the design:
- `QUERY_TAG` is supplied through `session_parameters` at connect time so every statement in the session is tagged, including ones whose query ID is never returned to the client.
- `iter_rows` streams with `fetchmany`, so memory is bounded by the batch size, and always closes the cursor.
- `submit` uses `execute_async`, which returns the query ID before the statement finishes.
- `classify` separates *permanent* errors, *transient* errors that are safe to retry only for reads or idempotent work, and *ambiguous* errors on writes. Unknown exceptions are not retried automatically.

### 7. Large results and types

| Method | Behavior |
|---|---|
| `fetchall()` | Loads everything in memory; fine for small lookups only |
| Iterate cursor / `fetchmany(n)` | Bounded memory; Python objects per row |
| `fetch_pandas_batches()` / `fetch_arrow_batches()` | Bounded memory with columnar batches; requires the pandas extra |
| `fetch_pandas_all()` | Whole result as one DataFrame; same memory risk as `fetchall` |

Type surprise: in the pandas fetch methods the connector documents that `NUMBER` columns come back as double-precision floats by default, with an option to return `decimal.Decimal`. For money, use decimals or integers in minor units and verify the conversion with a test. Integer columns containing NULL commonly become floats in pandas.

For hundreds of millions of rows, ask first whether Python should process them at all. Pushing the transformation into SQL, or unloading to a stage with `COPY INTO @stage` and reading files, usually beats pulling rows through a client connection.

### 8. Writing data

| Approach | Use when | Caveat |
|---|---|---|
| `executemany` INSERT | Small batches, control tables | Row-oriented; slow for volume |
| `write_pandas` | DataFrame to table in moderate volume | Stages Parquet files and runs `COPY`; supports temporary or transient target tables and overwrite; requires the pandas extra |
| Files to a stage, then `COPY INTO` | Large or recurring loads | Most control over file sizing, errors, and replay; see [Q-SF-LOAD-001](../questions/04-snowflake-ingestion-patterns.md#q-sf-load-001) |

### 9. Timeouts and ambiguous commits

A client-side timeout or dropped connection during a `MERGE` tells you the client stopped waiting. It does not tell you whether Snowflake finished the statement. Three states are possible: not run, still running, committed.

Procedure:

1. Record the query ID if you have it (`cursor.sfqid`). With `execute_async` the ID is returned immediately, so it exists even if the connection later drops. Check the status with `connection.get_query_status(query_id)`.
2. If the ID never arrived, search by tag. Because every statement in the session carries `QUERY_TAG` with run and batch identifiers, `find_statements_by_tag` above can find the statement. The `INFORMATION_SCHEMA.QUERY_HISTORY` table function has no data latency but covers only recent activity (about 7 days) and a limited number of rows; the `ACCOUNT_USAGE.QUERY_HISTORY` view covers a year but can lag by up to 45 minutes.
3. If the statement succeeded, do not rerun. Record the state and continue.
4. If it did not run or failed, rerun, relying on idempotent design: a stable batch, a deterministic key, and a de-duplicated source. See [Q-SF-INTEG-001](../questions/08-snowflake-data-integrity-and-constraints.md#q-sf-integ-001).

A retry decorator that repeats a `MERGE` without this check is safe only if the `MERGE` is idempotent by construction.

### 10. Retry layering

The connector has its own handling of some network and login errors. If the framework adds a retry decorator and the orchestrator adds job retries, a single outage can multiply: three layers of five attempts is up to 125 executions. Choose where retries live, set one overall deadline, use exponential backoff with jitter, and log attempt numbers. Retry only errors classified as transient and only when the operation is read-only or idempotent.

### 11. Cancellation

On shutdown or deadline, cancel running statements rather than leaving them consuming credits. The current Python Connector cursor API does not document an `abort_query(query_id)` method. Use Snowflake's `SYSTEM$CANCEL_QUERY` function from a separate control connection (the worker's synchronous query connection may be blocked), binding the query ID as a value:

~~~python
with control_connection.cursor() as cur:
    cur.execute("SELECT SYSTEM$CANCEL_QUERY(%s)", (query_id,))
    cancellation_result = cur.fetchone()
~~~

Track submitted query IDs so the framework can request cancellation and record the returned status. Cancellation can race with normal completion and is not proof that a write did not commit; reconcile the query outcome before retrying. The connector's `execute(..., timeout=...)` parameter is another option for statement-level timeouts.

### 12. Observability

- `QUERY_TAG` with application, run ID, and batch ID makes cost attribution and incident search possible (see [Q-SF-FWK-001](../questions/02-snowflake-framework-engineering.md#q-sf-fwk-001)). Tags aid attribution; they are not a security control.
- Log query IDs, row counts returned by statements (for example the inserted and updated counts of a `MERGE`), durations, retries, and error class. Never log credentials or row payloads.

### 13. Tests

The fake connection and cursor let you unit-test lifecycle and error mapping. These tests were run (17 tests, passing):

~~~python
import pytest
from snowflake.connector import errors

from sfclient import (
    Outcome, RunContext, SnowflakeClient, classify, find_statements_by_tag, qualified_name,
)


class FakeCursor:
    def __init__(self, rows=None, sfqid="01-fake"):
        self.rows, self.sfqid, self.executed, self.closed, self.async_sql = list(rows or []), sfqid, [], False, []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def execute_async(self, sql, params=None):
        self.async_sql.append((sql, params))

    def fetchmany(self, n):
        chunk, self.rows = self.rows[:n], self.rows[n:]
        return chunk

    def close(self):
        self.closed = True


class FakeConn:
    def __init__(self, rows=None):
        self.cursors, self.closed, self._rows = [], False, rows

    def cursor(self):
        cur = FakeCursor(self._rows)
        self.cursors.append(cur)
        return cur

    def close(self):
        self.closed = True


def make_client():
    holder = {}

    def connect(**kwargs):
        holder["kwargs"] = kwargs
        holder["conn"] = FakeConn([(i,) for i in range(5)])
        return holder["conn"]

    return SnowflakeClient(connect, RunContext("loader", "run-1", "batch-9")), holder


def test_session_sets_query_tag_and_always_closes():
    client, holder = make_client()
    with pytest.raises(RuntimeError):
        with client.session():
            raise RuntimeError("boom")
    assert holder["conn"].closed
    assert holder["kwargs"]["session_parameters"]["QUERY_TAG"] == '{"app":"loader","run_id":"run-1","batch_id":"batch-9"}'


def test_iter_rows_streams_in_batches_and_closes_cursor():
    client, holder = make_client()
    with client.session() as conn:
        assert list(client.iter_rows(conn, "SELECT 1", batch_size=2)) == [(0,), (1,), (2,), (3,), (4,)]
    assert holder["conn"].cursors[0].closed


def test_values_are_bound_not_interpolated():
    client, holder = make_client()
    with client.session() as conn:
        list(client.iter_rows(conn, "SELECT * FROM T WHERE NAME = %s", ("O'Brien'; DROP TABLE T;--",)))
    sql, params = holder["conn"].cursors[0].executed[0]
    assert "DROP" not in sql and params == ("O'Brien'; DROP TABLE T;--",)


@pytest.mark.parametrize("bad", ["customers; DROP TABLE x", "a b", "1abc", "a-b", "", 'x"y'])
def test_identifier_validation_rejects_injection(bad):
    with pytest.raises(ValueError):
        qualified_name("PROD", "SALES", bad)


def test_identifier_allow_list():
    allowed = frozenset({"PROD.SALES.CUSTOMER"})
    assert qualified_name("prod", "sales", "customer", allowed=allowed) == "PROD.SALES.CUSTOMER"
    with pytest.raises(ValueError):
        qualified_name("PROD", "SALES", "PAYROLL", allowed=allowed)


@pytest.mark.parametrize(
    "exc, is_write, expected",
    [
        (errors.ProgrammingError(msg="syntax error", errno=1003), True, Outcome.PERMANENT),
        (errors.OperationalError(msg="network timeout"), False, Outcome.TRANSIENT),
        (errors.OperationalError(msg="network timeout"), True, Outcome.AMBIGUOUS),
        (TimeoutError("read timed out"), True, Outcome.AMBIGUOUS),
        (KeyError("surprise"), False, Outcome.PERMANENT),
    ],
)
def test_error_classification(exc, is_write, expected):
    assert classify(exc, is_write=is_write) is expected


def test_submit_returns_query_id_without_waiting():
    client, holder = make_client()
    with client.session() as conn:
        assert client.submit(conn, "MERGE INTO t USING s ON 1=1 WHEN MATCHED THEN DELETE") == "01-fake"
    assert holder["conn"].cursors[0].async_sql


def test_reconciliation_query_is_bound_by_tag():
    client, holder = make_client()
    tag = '{"app":"loader","run_id":"run-1","batch_id":"batch-9"}'
    with client.session() as conn:
        find_statements_by_tag(client, conn, tag)
    sql, params = holder["conn"].cursors[0].executed[0]
    assert "QUERY_HISTORY" in sql and params == (tag,)
~~~

What fakes prove: the connection is closed on error, values are bound, identifiers are rejected when unsafe, the query tag is set, and errors map to the intended class. What they do not prove: that Snowflake accepts the SQL, that the role has privileges, or how a real timeout behaves. Those need integration tests in an ephemeral schema (see [Q-PY-TEST-004](../../01-python/questions/05-python-testing-snowflake-pipelines.md#q-py-test-004)). Fork pull requests should not receive Snowflake secrets; run unit tests for everyone and integration tests only for trusted branches or after approval.

<a id="q-sf-pyconn-001-follow-ups"></a>

### Q-SF-PYCONN-001 — Follow-up answers

1. **Service authentication:** Prefer key-pair authentication, OAuth, or supported workload identity/federation for non-interactive services. Avoid long-lived passwords where stronger service authentication is available. Store private keys/tokens in an approved secret manager, scope roles narrowly, rotate credentials, and monitor authentication.
2. **Connection lifecycle and threads:** Use context managers and deterministic close; generally use a separate connection/session per worker or thread rather than sharing mutable session state concurrently. Session state includes role, warehouse, database/schema, query tag, transaction state, and session parameters. Cursors share their connection's session.
3. **Binding and identifiers:** Client-side binding formats values into the statement client-side; server-side binding sends values separately using supported paramstyles. Values can be bound, but table/schema/column identifiers generally cannot. Validate identifiers against an allow-list and use safe identifier construction; never interpolate untrusted identifiers.
4. **Autocommit and DDL:** The connector's autocommit default is enabled unless configured otherwise (verify connector version/settings). Use explicit BEGIN/COMMIT/ROLLBACK for multi-statement DML that must be atomic. Snowflake DDL implicitly commits and cannot be treated as ordinary transactional DML inside that unit.
5. **Reading 200 million rows:** Avoid fetchall because it materializes the entire result in client memory. Iterate a cursor or use fetchmany for bounded row batches; fetch_pandas_batches can provide bounded columnar batches where appropriate. Check type fidelity, especially NUMBER/DECIMAL, timestamps, and NULLs, and write each batch to a durable sink.
6. **Writing methods:** executemany is suitable for modest parameterized batches but is not ideal for huge volumes. write_pandas is convenient for DataFrame bulk loads using staging/COPY mechanisms. Staged files plus COPY INTO are usually best for very large and restartable loads with explicit file tracking, schema validation, and error handling. Choose based on volume and correctness contract.
7. **MERGE timeout:** A client timeout only proves the client did not receive a timely response; the statement may still be running, may have committed, or may have failed. Capture query ID as early as possible, tag the statement with run/batch identity, search Query History by tag/session/time if the ID never arrived, inspect status/result and target state, then reconcile before retry.
8. **Async and cancellation:** Use asynchronous execution when the client must submit long-running work and poll independently or manage multiple statements. On shutdown, request cancellation using the supported connector/API path or SYSTEM$CANCEL_QUERY from a separate control connection; cancellation is not proof of rollback, so inspect final status and reconcile.
9. **Retry classification:** Retry transient connection/service errors only when safe. Treat syntax/permission/data-contract errors as permanent. A timeout or disconnect during a write is ambiguous and must be reconciled. The connector's internal retry, application decorator, and orchestrator retries can multiply attempts; use a single retry budget, idempotency keys, backoff/jitter, and durable run state.
10. **Observability:** Set structured query tags with application/team/environment/run/batch identifiers. Record query IDs, session/warehouse, statement type, timing, row counts, retry classification, and reconciliation status. Use Query History/Account Usage with awareness of latency and retention; never log secrets or sensitive payloads.
11. **Testing:** Unit-test SQL construction, binding, identifier allow-lists, lifecycle, retry classification, query tagging, and reconciliation with fakes. Integration-test actual SQL, grants, transactions, data types, async/cancel behavior, and timeout/ambiguous-commit recovery against a controlled Snowflake schema. Fakes cannot prove warehouse SQL semantics or real failure behavior.


### 15. Evaluation signals

- **Weak:** Password in an environment variable, f-strings, `fetchall`, retry everything.
- **Competent:** Key-pair auth, bound parameters, context managers, `fetch_pandas_batches`.
- **Strong:** Per-worker connections, allow-listed identifiers, query-tag-based reconciliation, retry classification with an ambiguous state, correct type handling.
- **Exceptional:** Accounts for retry amplification across layers, cancellation, idempotent design, credential protection in CI, and honest limits of fakes.

**Red flags:** treating a timeout as a failed write; believing bind variables protect identifiers; sharing one connection's mutable session state across threads without thought; hardcoded credentials.

### 16. Interviewer calibration

Do not require every connector method name from memory. Require the *concepts*: binding versus identifiers, ambiguous timeout, bounded fetch, and tag-based traceability. Version-sensitive details (authentication options, connector parameters, query history limits) should be checked against current documentation.

### 17. References

- [Python Connector API](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api)
- [Using the Python Connector](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-example)
- [Planning for the deprecation of single-factor password sign-ins](https://docs.snowflake.com/en/user-guide/security-mfa-rollout)
- [Account Usage and Information Schema differences](https://docs.snowflake.com/en/sql-reference/account-usage)

The wrapper and tests ran against fake connections with the Python connector package installed (to import its error classes), and the connector API names used were checked against the installed package. No Snowflake account was available, so SQL and timeout behavior are not executed claims.

---

## Challenge prompt answers

These responses map to the four challenge prompts in the [Python Connector question](../questions/10-snowflake-python-connector.md).

<a id="q-sf-pyconn-001-challenges"></a>

1. **Table name from trusted config:** Configuration is still an input boundary and can be modified, misconfigured, or populated from upstream metadata. Bind variables protect values, not SQL identifiers. Validate database/schema/table names against an allow-list and use identifier-safe construction; keep the runtime role least-privileged.
2. **Retrying five times:** A write can commit in Snowflake while the client loses the response. The decorator interprets the timeout as failure and replays a non-idempotent INSERT, duplicating rows. Classify write timeouts as ambiguous, query by run/batch tag or durable marker, reconcile target state, and retry only when safe.
3. **Pandas floats for NUMBER(18,2):** Pandas/NumPy conversion can represent numeric values as binary floating point, which cannot exactly represent every decimal fraction and can lose precision for large values. Use connector options/types that preserve Decimal where supported, or retain integer minor units for fixed-scale money; assert dtype and exact values in tests.
4. **Fork pull requests and credentials:** Do not expose Snowflake secrets to untrusted fork workflows. Run unit/static tests without credentials; run account integration tests only on trusted branches or after an explicit approval gate in a protected environment, using short-lived least-privilege credentials and audit logging.

