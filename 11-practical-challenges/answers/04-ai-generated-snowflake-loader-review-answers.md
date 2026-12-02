# Review an AI-Generated Snowflake Loader — Detailed Answers

<a id="q-practical-sf-001"></a>

## Q-PRACTICAL-SF-001 — Review and Repair an AI-Generated Snowflake Loader Before Merge

[Back to question](../questions/04-ai-generated-snowflake-loader-review.md#q-practical-sf-001)

### 1. What this tests

Whether the candidate can review code they did not write, prioritize by risk, and fix it without being anchored by the generated structure. A strong reviewer finds security first, then correctness, then performance, and proposes a repair while explaining why. A weak reviewer says "looks fine" or comments on naming.

### 2. Findings, in the order a strong reviewer raises them

| # | Finding | Category | Consequence |
|---|---|---|---|
| 1 | Hardcoded password, and a role of `ACCOUNTADMIN` | Security | Credential in source control; any bug runs with the most powerful role. Service users are also moving away from passwords |
| 2 | SQL built with f-strings from `table_name` | Security | Identifier injection: `customers; DROP TABLE payroll` is a valid payload |
| 3 | Values interpolated into SQL (`'{r['name']}'`) | Security and correctness | `O'Brien` breaks the statement; a crafted name injects SQL |
| 4 | Duplicate source rows are not reduced before `MERGE` | Correctness | Two versions of one customer make the merge nondeterministic or silently wrong (see [Q-SF-INTEG-001](../../04-snowflake/questions/08-snowflake-data-integrity-and-constraints.md#q-sf-integ-001)) |
| 5 | `CREATE OR REPLACE TABLE ..._stage` on a shared name | Correctness | Two concurrent runs replace each other's staging table; also drops history and grants |
| 6 | `INSERT ... VALUES` without a column list in the merge | Correctness | Breaks silently when column order or count changes |
| 7 | Connection never closed, no error handling | Resource lifecycle | Leaked sessions; partial work with no clear state |
| 8 | Row-by-row `INSERT` in a loop | Performance | One round trip per row; ten million rows is impractical |
| 9 | Returns `cur.fetchall()` after `MERGE` | Correctness | Returns the merge's summary row in an unlabeled form; no counts logged, no reconciliation |
| 10 | Credentials and connection created inside the function | Testability | Cannot be tested without a real account; no injection seam |
| 11 | No logging, query tag, or run ID | Operability | Cost and incidents cannot be traced |
| 12 | No ordering contract, idempotency thinking, or transaction boundary | Design | A retry after a timeout may repeat work with no evidence of what committed (see [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001)) |

**Block on** items 1 to 5 and 12. Items 7 to 11 are required fixes in the same change, since they are small once the structure is corrected. Style comments are last.

### 3. Specific questions

- **`O'Brien`:** the generated statement becomes `VALUES (1, 'O'Brien')`, which is a syntax error. With a hostile value the statement can be altered. Values must be bound as parameters.
- **`customers; DROP TABLE payroll`:** identifiers cannot be bound as parameters. Validate each part against a strict pattern and an allow-list, and construct the name from validated parts. (Whether multiple statements execute from one call depends on connector settings; do not rely on that to excuse the defect.)
- **Concurrent runs:** both execute `CREATE OR REPLACE` on the same stage name, so each run can destroy the other's staged rows mid-flight; a merge may see another run's data or none.
- **Duplicates:** a target row matching several source rows that would update it is nondeterministic. Before fixing, decide the **ordering contract**: here `source_seq` is the version, and `(id, source_seq)` must be unique or "latest" is undefined.
- **`fetchall()` after `MERGE`:** returns one row of summary counts (rows inserted, rows updated), not data. The function should return labeled counts and log them.
- **Credentials:** from a secret store or the platform, through an injected connection factory; a least-privilege role; no `ACCOUNTADMIN`.
- **Ten million rows:** row inserts are the wrong path. Write files to a stage and `COPY INTO` a staging table, or use `write_pandas` for moderate DataFrame volume (see [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001)).
- **The assistant's tests:** typically mock the connector and assert that `execute` was called, possibly with the same f-string the code builds, so the tests mirror the implementation and pass regardless of injection or duplication defects.
- **`CREATE TABLE IF NOT EXISTS` instead:** it removes the replace behavior but not the shared name, so concurrent runs still interleave rows in one staging table. Use a per-run temporary table.
- **Keeping the signature:** you must still change the credential and connection handling, which means a dependency has to be injected or loaded safely; keep the public signature only if a wrapper provides the connection.

### 4. A corrected version

The function below keeps the same job (upsert customers) with these changes: the connection comes from an injected `connect` function; the target is validated against an allow-list; staging is a per-run **temporary** table; values are bound; the source is checked for an unambiguous ordering and reduced deterministically with `QUALIFY ROW_NUMBER()`; the `MERGE` names its columns; labeled counts are returned and logged; and the connection and cursor are always closed. It is illustrative: it still inserts staged rows with `executemany` in chunks, which suits modest volumes. For large volumes use staged files and `COPY INTO`.

~~~python
from __future__ import annotations

import logging
import re
import uuid
from typing import Any, Callable, Mapping, Sequence

log = logging.getLogger(__name__)
_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_$]{0,254}")
ALLOWED_TARGETS = frozenset({"PROD.SALES.CUSTOMER"})  # in real code: from validated metadata
CHUNK = 5_000


def _qualified(name: str, allowed: frozenset[str]) -> str:
    parts = name.split(".")
    if len(parts) != 3 or not all(_PART.fullmatch(p) for p in parts):
        raise ValueError(f"invalid object name: {name!r}")
    canonical = ".".join(p.upper() for p in parts)
    if canonical not in allowed:
        raise ValueError(f"target not allow-listed: {canonical}")
    return canonical


def load_customers(
    connect: Callable[..., Any],
    target: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    allowed: frozenset[str] = ALLOWED_TARGETS,
) -> dict[str, int]:
    """Upsert customers. Illustrative: credentials, role and warehouse come from the caller."""
    target_name = _qualified(target, allowed)
    stage = f"STG_CUSTOMER_{uuid.uuid4().hex[:8].upper()}"
    params = [(r["id"], r["name"], r["source_seq"]) for r in rows]
    conn = connect(session_parameters={"QUERY_TAG": f'{{"app":"customer_load","run_id":"{run_id}"}}'})
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                f"CREATE TEMPORARY TABLE {stage} "
                "(customer_id NUMBER NOT NULL, name VARCHAR, source_seq NUMBER NOT NULL)"
            )
            for i in range(0, len(params), CHUNK):
                cur.executemany(
                    f"INSERT INTO {stage} (customer_id, name, source_seq) VALUES (%s, %s, %s)",
                    params[i : i + CHUNK],
                )
            # Ordering contract: (customer_id, source_seq) must be unique, or "latest" is undefined.
            cur.execute(
                f"SELECT COUNT(*) FROM (SELECT 1 FROM {stage} "
                "GROUP BY customer_id, source_seq HAVING COUNT(*) > 1)"
            )
            if cur.fetchone()[0]:
                raise ValueError("ambiguous source: duplicate (customer_id, source_seq)")
            cur.execute(
                f"MERGE INTO {target_name} t USING ("
                f"SELECT customer_id, name FROM {stage} "
                "QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY source_seq DESC) = 1"
                ") s ON t.customer_id = s.customer_id "
                "WHEN MATCHED THEN UPDATE SET t.name = s.name "
                "WHEN NOT MATCHED THEN INSERT (customer_id, name) VALUES (s.customer_id, s.name)"
            )
            inserted, updated, deleted = cur.fetchone()
            result = {
                "staged": len(params),
                "inserted": inserted,
                "updated": updated,
                "deleted": deleted,
            }
            log.info("customer_load_done", extra={"run_id": run_id, "query_id": cur.sfqid, **result})
            return result
        finally:
            cur.close()
    finally:
        conn.close()
~~~

### 5. Tests

These ran with `pytest` (6 tests passing). Four use a fake connection to check lifecycle, binding, and validation; one checks the `MERGE` logic on DuckDB, which shares `QUALIFY` and `MERGE` syntax. DuckDB cannot reproduce Snowflake-specific behavior such as the deterministic-merge error, which needs a Snowflake integration test (see [Q-PY-TEST-004](../../01-python/questions/05-python-testing-snowflake-pipelines.md#q-py-test-004)).

~~~python
import duckdb
import pytest

from loader import load_customers

ALLOWED = frozenset({"PROD.SALES.CUSTOMER"})


class Cur:
    def __init__(self, dup_count=0, merge_result=(2, 1, 0)):
        self.executed, self.many, self.closed = [], [], False
        self.dup_count, self.merge_result, self._next, self.sfqid = dup_count, merge_result, None, "01-q"

    def execute(self, sql, params=None):
        self.executed.append(sql)
        self._next = (self.dup_count,) if sql.startswith("SELECT COUNT") else self.merge_result if sql.startswith("MERGE") else None

    def executemany(self, sql, seq):
        self.many.append((sql, list(seq)))

    def fetchone(self):
        return self._next

    def close(self):
        self.closed = True


class Conn:
    def __init__(self, cur):
        self.cur, self.closed, self.kwargs = cur, False, None

    def cursor(self):
        return self.cur

    def close(self):
        self.closed = True


def run(cur, rows, target="prod.sales.customer"):
    holder = {}

    def connect(**kw):
        holder["conn"] = Conn(cur); holder["conn"].kwargs = kw
        return holder["conn"]

    return load_customers(connect, target, rows, run_id="r1", allowed=ALLOWED), holder


ROWS = [{"id": 101, "name": "Meera O'Brien", "source_seq": 3}, {"id": 101, "name": "Meera", "source_seq": 2}]


def test_values_are_bound_and_never_interpolated_into_sql():
    cur = Cur()
    result, holder = run(cur, ROWS)
    assert result == {"staged": 2, "inserted": 2, "updated": 1, "deleted": 0}
    assert all("O'Brien" not in sql for sql in cur.executed)
    assert cur.many[0][1][0] == (101, "Meera O'Brien", 3)
    assert holder["conn"].closed and cur.closed
    assert "QUERY_TAG" in holder["conn"].kwargs["session_parameters"]


@pytest.mark.parametrize("target", ["prod.sales.customer; drop table x", "prod.sales", "prod.sales.payroll"])
def test_unsafe_or_unlisted_targets_are_rejected_before_connecting(target):
    with pytest.raises(ValueError):
        load_customers(lambda **kw: pytest.fail("must not connect"), target, ROWS, run_id="r1", allowed=ALLOWED)


def test_ambiguous_ordering_stops_before_merge_and_still_closes():
    cur = Cur(dup_count=1)
    holder = {}

    def connect(**kw):
        holder["conn"] = Conn(cur)
        return holder["conn"]

    with pytest.raises(ValueError, match="ambiguous source"):
        load_customers(connect, "prod.sales.customer", ROWS, run_id="r1", allowed=ALLOWED)
    assert not any(sql.startswith("MERGE") for sql in cur.executed)
    assert holder["conn"].closed


def test_the_merge_logic_gives_the_expected_rows_on_a_real_sql_engine():
    """DuckDB shares QUALIFY/MERGE syntax, so it can check the logic (not Snowflake-specific behavior)."""
    con = duckdb.connect()
    con.execute("CREATE TABLE customer (customer_id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO customer VALUES (101, 'Asha'), (102, 'Ravi')")
    con.execute("CREATE TABLE stg (customer_id INTEGER, name VARCHAR, source_seq INTEGER)")
    con.execute("INSERT INTO stg VALUES (101, 'Meera O''Brien', 3), (101, 'Meera', 2), (103, 'Kabir', 1)")
    con.execute(
        "MERGE INTO customer t USING ("
        "SELECT customer_id, name FROM stg "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY source_seq DESC) = 1"
        ") s ON t.customer_id = s.customer_id "
        "WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT (customer_id, name) VALUES (s.customer_id, s.name)"
    )
    assert con.execute("SELECT * FROM customer ORDER BY 1").fetchall() == [
        (101, "Meera O'Brien"), (102, "Ravi"), (103, "Kabir"),
    ]
~~~

What the tests prove:
- values are passed as parameters and never appear in SQL text (`O'Brien` case);
- unsafe or unlisted targets are rejected before any connection is opened;
- an ambiguous ordering stops the load before `MERGE`, and the connection still closes;
- the reduction plus merge produces the expected rows on a real SQL engine (customer 101 takes the higher `source_seq`, 102 is untouched, 103 is inserted).

What they do not prove: that Snowflake accepts the SQL as written, that the role has privileges, how a timeout behaves, or concurrent-run behavior.

### 6. Remaining production concerns (deliberately not solved here)

- Secret loading, key rotation, and the actual connection factory.
- Idempotency across retries: a durable batch ID and commit evidence, with reconciliation by query tag after a timeout.
- Bulk loading for large inputs, with file sizing and error policy.
- Reconciliation of source count, staged count, and applied counts.
- Schema validation of incoming rows (types, required fields) before staging.
- Metrics and alerts.

### 7. Follow-up answers (summary)

1. Security: 1 to 3. Correctness: 4 to 6, 9, 12. Performance: 8. Lifecycle, testability, operability: 7, 10, 11. Block on 1 to 5 and 12.
2. Syntax error or injection; identifiers must be validated, values bound.
3. Staging-table collision and interleaving.
4. Nondeterministic merge; define and validate the ordering contract first.
5. A summary row of counts; return labeled counts.
6. Secret store through an injected factory; least privilege.
7. Inject the connection factory; fakes test lifecycle and binding; a real engine tests SQL.
8. Staged files plus `COPY INTO`, or `write_pandas`.
9. They mirror the implementation, usually with mocks.

**Challenge prompts**
- The second-run issue is the nondeterministic or duplicate-sensitive `MERGE` if the second run contains different versions, and the stage replacement if it overlaps another run.
- `IF NOT EXISTS` does not give per-run isolation.
- Credentials and connection handling must change regardless of the signature.

### 8. Evaluation signals

- **Weak:** "Looks fine," or only comments on style and names.
- **Competent:** Finds the credentials, injection, row-by-row insert, and unclosed connection.
- **Strong:** Finds the duplicate-source and staging-collision issues, prioritizes by risk, and writes a repair with tests that distinguish real behavior from mocks.
- **Exceptional:** Raises idempotency and ambiguous-commit handling unprompted, explains why the generated tests were insufficient, and identifies what the fixed version still does not cover.

**Red flags:** assuming generated tests prove correctness; fixing syntax issues but leaving injection; keeping `ACCOUNTADMIN`; no mention of duplicates or concurrency.

### 9. Interviewer calibration

Count findings, but weight order and reasoning more than total. A candidate who finds eight issues in a sensible priority order and fixes them correctly is stronger than one who lists twelve unordered. Do not require the exact repair above; accept any design that binds values, validates identifiers, isolates staging, defines ordering, and closes resources.

The loader and tests were executed with `pytest` on Python 3.12 using fake connections and DuckDB. They were not run against a Snowflake account.

---

## Progressive follow-up answers

These answers follow the eight numbered prompts in the [AI-generated Snowflake loader review](../questions/04-ai-generated-snowflake-loader-review.md).

<a id="q-practical-sf-001-follow-ups"></a>

### Q-PRACTICAL-SF-001 — Follow-up answers

1. **Classify and prioritize:** Security blockers include hardcoded credentials, ACCOUNTADMIN, SQL injection through identifiers/values, and unsafe privilege scope. Correctness blockers include nondeterministic duplicate source handling, shared stage collisions, unsafe retries, and ambiguous commit behavior. Performance/maintainability issues include row-at-a-time inserts, no batching, unclosed resources, poor reporting, and untestable global connection creation. Block merge for security/correctness risks first.
2. **O'Brien and malicious table name:** The name O'Brien breaks or changes the SQL literal when interpolated; bind it as a value. A table name containing SQL syntax can inject a second statement if concatenated; values cannot bind identifiers, so validate the qualified name against an allow-list and use safe identifier construction.
3. **Concurrent runs:** Both runs can replace or write the same shared staging table, interleave rows, and merge each other's input. One run can drop another's staging data. Use run-scoped staging, batch identity, controlled ownership/leases, and idempotent target application.
4. **Two rows for one customer:** If both source rows match one target row, Snowflake MERGE can be nondeterministic or error depending on matched action/session settings; if the target key is absent and only NOT MATCHED INSERT exists, both source rows can be inserted. Decide winner by source_seq and stable tie-breaker, reject conflicting ties, and deduplicate before MERGE.
5. **fetchall after MERGE:** MERGE normally returns statement status/row-count metadata, not a result set of changed business rows; fetchall may fail or return no meaningful rows. Report structured status, query ID, rows inserted/updated/deleted, batch ID, and reconciliation result from statement metadata/history.
6. **Credentials, role, warehouse:** Use key-pair/OAuth/workload identity where appropriate, secret manager/rotation, environment configuration, and a dedicated least-privilege role/warehouse. Never embed passwords or ACCOUNTADMIN in code.
7. **Test without Snowflake:** Inject connection/cursor factories and test binding, identifier validation, transaction lifecycle, error classification, retry policy, and query tagging with fakes. Real Snowflake integration tests are required for SQL semantics, privileges, transactions, MERGE behavior, and ambiguous timeout recovery.
8. **Ten million rows:** Avoid row-by-row INSERT. Use write_pandas or staged files plus COPY INTO, or a supported bulk binding/batch method. Choose based on row volume, file format, schema, and error handling; preserve run/file identity and reconciliation.
9. **Why generated unit test passes:** It likely mocks cursor.execute and asserts that SQL was called, or mirrors the same incorrect assumptions as the implementation. It does not test actual Snowflake SQL, injection, concurrency, duplicate semantics, transaction commit, or replay. Add behavior-focused negative tests and account integration tests.

### Challenge prompt answers

- **Second-run-only issue:** CREATE OR REPLACE destroys/recreates the shared stage and may invalidate or disrupt concurrent/repeated runs; stale stage contents and duplicate source versions can also make the second MERGE behave differently. Isolate staging by run and avoid replacing shared state.
- **CREATE TABLE IF NOT EXISTS:** It avoids dropping an existing stage but does not isolate runs or prevent concurrent writers from inserting into the same shared stage. Use run-scoped names/keys and a lock/claim protocol.
- **Keep function signature:** Inject configuration/connection dependencies internally or via a factory, validate table identifiers, bind values, deduplicate by source_seq, use isolated staging and bulk writes, close resources, and return structured status. The signature does not justify keeping unsafe internals.

