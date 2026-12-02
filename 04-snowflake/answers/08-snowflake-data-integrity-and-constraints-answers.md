# Snowflake Data Integrity Without Enforced Constraints — Detailed Answers

<a id="q-sf-integ-001"></a>

## Q-SF-INTEG-001 — Prove Data Integrity When Constraints Are Not Enforced: Duplicates, Idempotent Loads, and MERGE Failures

[Back to question](../questions/08-snowflake-data-integrity-and-constraints.md#q-sf-integ-001)

### 1. What this tests

Whether the candidate carries relational-database assumptions into an analytical platform. "A primary key prevents duplicates" is true in PostgreSQL and false on a standard Snowflake table. A strong candidate states the platform rule, predicts both incidents from it, and moves integrity checks into the pipeline.

### 2. What Snowflake enforces

| Constraint | Standard table | Hybrid table |
|---|---|---|
| NOT NULL | Enforced | Enforced |
| CHECK | Enforced (supported on standard tables) | Not supported |
| PRIMARY KEY | Defined, **not enforced** | Required, enforced |
| UNIQUE | Defined, **not enforced** | Enforced |
| FOREIGN KEY | Defined, **not enforced** | Enforced (referential integrity) |

Snowflake does not enforce PRIMARY KEY, UNIQUE, or FOREIGN KEY on standard tables. The declarations remain useful as metadata, for tool integration, and for migrating DDL.

The `RELY` property tells the optimizer it may trust a constraint (for example, to eliminate unnecessary joins). It is a promise by the engineer, not a check by the engine. Setting `RELY` on a key that actually contains duplicates can make queries return wrong results, so it belongs only on keys that a validation gate proves unique.

Version note: constraint support differs by table type and changes over time; verify against the current [constraints overview](https://docs.snowflake.com/en/sql-reference/constraints-overview).

### 3. Incident 1: the double insert

With the declared primary key unenforced, running `INSERT INTO CUSTOMER SELECT ...` twice produces two copies of every row, and no error. Worked example (validated on DuckDB, which shares the SQL used here):

Staging:

| customer_id | name | source_seq | event_id |
|---:|---|---:|---|
| 101 | Asha K | 6 | e3 |
| 101 | Asha | 5 | e2 |
| 103 | Meera K | 3 | e4 |
| 103 | Meera | 2 | e1 |

De-duplicated source (latest per key):

~~~sql
SELECT customer_id, name, source_seq
FROM STG_CUSTOMER
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY customer_id
  ORDER BY source_seq DESC, event_id DESC) = 1;
~~~

| customer_id | name | source_seq |
|---:|---|---:|
| 101 | Asha K | 6 |
| 103 | Meera K | 3 |

Inserting that result twice into an empty table leaves two rows each for 101 and 103. Detection:

~~~sql
SELECT customer_id, COUNT(*) AS copies
FROM CUSTOMER
GROUP BY customer_id
HAVING COUNT(*) > 1;
~~~

Expected after the double run: `(101, 2)` and `(103, 2)`. Run this as a post-load gate that fails the batch, not as an occasional audit.

### 4. Incident 2: when MERGE is deterministic

Per Snowflake's documentation, a merge is deterministic when, for every target row, either:
- one or more source rows satisfy `WHEN MATCHED ... THEN DELETE` and no other source rows satisfy any matched clause, **or**
- exactly one source row satisfies a `WHEN MATCHED ... THEN UPDATE` clause and no other source rows satisfy any matched clause.

When a target row joins several source rows that would update it, the result is nondeterministic. The session parameter `ERROR_ON_NONDETERMINISTIC_MERGE` defaults to `TRUE`, so the statement fails with a duplicate-row error. That is the safe outcome.

*What changed after six months:* the source began to contain two rows for a key that already existed in the target. Until then it was unique, perhaps by luck rather than by contract.

*Why `FALSE` is dangerous:* with the parameter set to `FALSE` the merge no longer errors; Snowflake picks one of the matching source rows to update the target, and which one is not defined. The job is green and the data may be wrong, differently on different runs. The error was reporting a real defect (a violated source contract), and silencing it hides the defect.

*The insert-only case:* if the key is absent from the target and the source holds it twice, `WHEN NOT MATCHED THEN INSERT` does not fail. The target receives one row per source duplicate, which is the same silent duplication as incident 1.

**Fix the input, not the parameter:** de-duplicate the source with a deterministic ordering (section 3's `QUALIFY`), or `GROUP BY` the key, so each target row meets at most one source row.

### 5. Idempotent design

Idempotency belongs to the whole operation:

1. **Stable input boundary.** A batch ID and an immutable staged set; a retry reads the same rows.
2. **Declared ordering contract.** For each business key, a version that is unique per key (for example `source_seq`), plus a stable tie-breaker such as `event_id`. If the source cannot guarantee it, that is a contract defect to raise with the producer.
3. **Deterministic reduction** to one row per key before the merge.
4. **MERGE on the full business key** with explicit `UPDATE`, `INSERT`, and (if applicable) `DELETE` rules.
5. **Rerun behavior.** Running the same batch again updates the same rows to the same values and inserts nothing new. An alternative is to delete by batch ID and insert inside one transaction.
6. **Validation gate.** After the merge, assert key uniqueness and compare counts.

`INSERT ... WHERE NOT EXISTS (...)` is not a complete answer: two source rows for a key are both "not existing" when evaluated, so both are inserted, and two concurrent runs can race.

### 6. Hybrid tables

A hybrid table enforces PRIMARY KEY, UNIQUE, and FOREIGN KEY and fits transactional, low-latency, single-row patterns. It does not turn an analytical table into one: it has different performance characteristics, different feature support (for example, CHECK constraints are supported and enforced on both standard and hybrid tables; on hybrid tables they must be defined at creation time, and COPY INTO has special error-handling limitations), and it does not remove the need to validate upstream data. Choose it for operational lookups with enforced keys, not as a shortcut for de-duplication.

### 7. Tests

| Test | Setup | Assertion |
|---|---|---|
| Duplicate source rows | Two rows for one key, different versions | Exactly one target row, from the higher version |
| Tie | Same key and version, different `event_id` | Same winner on every run and any input order |
| Unresolvable tie | Same key, version, and `event_id` | Batch rejected by the contract check |
| Rerun | Run the batch twice | Target identical after run 2; counts unchanged |
| Preexisting duplicates in target | Seed a duplicate | Validation gate fails the run |
| Parameter | Session with `ERROR_ON_NONDETERMINISTIC_MERGE = TRUE` and duplicate matching source | Statement errors (Snowflake integration test) |

The last test needs a real Snowflake session; a generic SQL engine does not reproduce this behavior.

### 8. Production safeguards

- A uniqueness assertion after every load, failing the run on violation.
- Row-count reconciliation between source batch, staged set, and applied counts.
- Alerting on any change to `ERROR_ON_NONDETERMINISTIC_MERGE` in sessions or deployment code (review it like a security setting).
- A documented source contract for versions and ordering.
- Query tags carrying batch IDs so a bad batch can be isolated and replayed.

<a id="q-sf-integ-001-follow-ups"></a>

### Q-SF-INTEG-001 — Follow-up answers

1. **After the double insert:** Standard Snowflake tables generally enforce NOT NULL but not PRIMARY KEY, UNIQUE, or FOREIGN KEY constraints; CHECK constraints are enforced on standard tables (as are NOT NULL constraints); PRIMARY KEY, UNIQUE, and FOREIGN KEY constraints are generally not enforced on standard tables. A repeated INSERT can therefore create duplicate CUSTOMER_ID rows. Hybrid tables enforce PRIMARY KEY, UNIQUE, FOREIGN KEY, NOT NULL, and CHECK constraints, subject to feature-specific limitations. Validate the table type and current documentation.
2. **Why constraints are accepted and RELY:** Standard-table key declarations can document relationships and support metadata/optimizer reasoning without enforcing uniqueness. RELY tells Snowflake it may rely on the declared constraint for optimization; if the data violates it, query results can be incorrect. Set RELY only after independently proving and continuously maintaining the invariant.
3. **Duplicate query and placement:** Use GROUP BY CUSTOMER_ID HAVING COUNT(*) > 1, scoped to the affected target or batch. Run a source uniqueness gate before MERGE and a target uniqueness/reconciliation gate after load; fail publication on violations.
4. **Why MERGE changed after six months:** The source may previously have had one matching row per target key but now contains duplicates, changed ordering, or new target/source overlap. A MERGE is deterministic only when each target row matches at most one source row for an updating/deleting action (and source logic defines a unique winner); unmatched duplicate source rows can still each insert if only NOT MATCHED is specified.
5. **ERROR_ON_NONDETERMINISTIC_MERGE=FALSE:** It suppresses the nondeterministic-merge error and allows an arbitrary matching source row to determine the update/delete result. It does not deduplicate the source or establish a correct winner, so it can hide data corruption.
6. **Two source rows for absent key, insert-only clause:** It may insert both rows because neither source row matches an existing target row. Deduplicate and validate the source before MERGE; target-side matching alone does not protect against duplicate source keys.
7. **Idempotent design:** Freeze a batch/source boundary, validate keys and versions, reject conflicting ties, reduce to one deterministic source row per target key, MERGE on the business key with a version predicate, and define delete/tombstone semantics. Replaying the same batch must leave target state unchanged; use a durable batch marker and post-merge uniqueness/reconciliation checks.
8. **When hybrid table fits:** Use it for operational, low-latency transactional workloads that need enforced keys and point lookups. It does not automatically solve upstream duplicate events, batch deduplication, analytical-scale scans, or all relational constraints; check feature/scale limitations before choosing it.
9. **Testing:** Test duplicate source keys, duplicate target keys, same-version conflicting payloads, deterministic tie-breaking under reordered input, absent target keys with duplicate source rows, rerunning the same batch, concurrent attempts, and the actual session parameter behavior in Snowflake.
10. **Production safeguards:** Add pre-merge source uniqueness/conflict gates, post-merge target uniqueness checks, durable run/batch IDs, source version contracts, query tags, concurrency control, reconciliation, alerting on parameter changes, and an explicit quarantine/recovery process. Treat a green job status as insufficient without data-quality evidence.


### 10. Evaluation signals

- **Weak:** "The primary key prevents duplicates." Turns the parameter off to make the job pass.
- **Competent:** Knows keys are not enforced; de-duplicates the source with `ROW_NUMBER`.
- **Strong:** States the deterministic-merge rules, explains why `FALSE` hides data corruption, and builds a uniqueness gate and rerun test.
- **Exceptional:** Ties constraint metadata (`RELY`) to proof obligations, designs the ordering contract with the producer, and knows when a hybrid table is and is not appropriate.

**Red flags:** assuming RDBMS constraint semantics; silencing errors; treating MERGE alone as idempotent; relying on `NOT EXISTS` for uniqueness.

### 11. Interviewer calibration

Do not penalize a candidate who forgets the exact parameter name if they describe the behavior. Do penalize recommending the parameter change as a fix. Check version-sensitive details (supported constraint types, table types) against current documentation.

### 12. References

- [Overview of constraints](https://docs.snowflake.com/en/sql-reference/constraints-overview)
- [CREATE | ALTER TABLE ... CONSTRAINT](https://docs.snowflake.com/en/sql-reference/sql/create-table-constraint)
- [MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge)

The de-duplication and double-insert examples were run on DuckDB to confirm outputs; Snowflake-specific behavior (constraint enforcement, deterministic-merge errors) is taken from the documentation above and was not executed against a Snowflake account.

---

## Challenge prompt answers

These responses map to the three challenge prompts in the [data-integrity question](../questions/08-snowflake-data-integrity-and-constraints.md).

<a id="q-sf-integ-001-challenges"></a>

1. **Can BI trust declared PRIMARY KEY?** Not on a standard Snowflake table merely because the constraint is declared. Standard-table primary/unique/foreign-key constraints are generally metadata and are not enforced; prove uniqueness with pipeline gates before declaring RELY or allowing optimizer assumptions.
2. **Two source rows share a version:** The source contract should guarantee a unique, monotonically ordered version per business key, or provide a deterministic secondary sequence/event ID. If two conflicting rows remain indistinguishable, reject/quarantine them rather than choose an arbitrary winner.
3. **INSERT WHERE NOT EXISTS:** It does not resolve duplicate keys within the source batch, and concurrent writers can race between the existence check and insert. Deduplicate and validate the source, serialize/coordinate writers or use a suitable enforced-key design, then use a deterministic idempotent apply step.

