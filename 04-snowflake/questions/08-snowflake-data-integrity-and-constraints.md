# Snowflake Data Integrity Without Enforced Constraints — Interview Questions

<a id="q-sf-integ-001"></a>

## Q-SF-INTEG-001 — Prove Data Integrity When Constraints Are Not Enforced: Duplicates, Idempotent Loads, and MERGE Failures

**Difficulty:** Senior  
**Category:** Data integrity, idempotency, MERGE semantics, and migration assumptions  
**Question type:** Prediction + incident diagnosis + design  
**Competencies:** Constraint enforcement, deterministic MERGE, idempotent load design, validation gates

**Scenario**

A team migrated a customer dimension from PostgreSQL. The Snowflake DDL kept the old definition:

~~~sql
CREATE TABLE CUSTOMER (
  CUSTOMER_ID NUMBER NOT NULL PRIMARY KEY,
  NAME        VARCHAR
);
~~~

Two incidents followed:

1. A nightly `INSERT INTO CUSTOMER SELECT ... FROM STG_CUSTOMER` ran twice because the orchestrator retried after a timeout. Nobody saw an error.
2. A separate `MERGE` had worked for six months, then failed with a duplicate-row error. A developer "fixed" it by setting `ERROR_ON_NONDETERMINISTIC_MERGE = FALSE`. The job turned green.

**Primary question**

Predict what happened in each incident and why, explain what Snowflake does and does not enforce, and design the load so that reruns are safe and duplicate keys cannot reach the target unnoticed.

**Progressive follow-ups**

1. After the double run, does `CUSTOMER` contain duplicate `CUSTOMER_ID` values? Which constraint types are enforced on a standard table, and which on a hybrid table?
2. Why does Snowflake accept constraint definitions it does not enforce? What does the `RELY` property do, and what is the risk of setting it on unverified data?
3. Write a query that finds duplicate keys in the target, and say where in the pipeline it should run.
4. The MERGE ran cleanly for six months. What changed? State exactly when a merge is deterministic and when it is not.
5. What does `ERROR_ON_NONDETERMINISTIC_MERGE = FALSE` change about the data, not only about the error?
6. The source has two rows for key 103 and the key is absent from the target. The MERGE has only `WHEN NOT MATCHED THEN INSERT`. Does it fail?
7. Design the idempotent version: input boundary, deterministic de-duplication, MERGE key, and rerun behavior.
8. When would a hybrid table be a reasonable answer, and what does it not fix?
9. How would you test duplicate source rows, tie-breaking, and rerun idempotency?
10. Which production safeguards would you add so a violation is caught in minutes rather than months?

**Challenge prompts**

- A reviewer says "the PRIMARY KEY is declared, so the BI tool can trust uniqueness." Respond.
- Two source rows for a key have the same version number. What should the source contract guarantee?
- The candidate proposes `INSERT ... WHERE NOT EXISTS`. What race or duplicate-source problem remains?

**Related existing questions:** [Q-SF-FWK-001](../questions/02-snowflake-framework-engineering.md#q-sf-fwk-001) (MERGE and idempotency in a shared framework), [Q-SF-CDC-001](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-cdc-001). This question isolates constraint enforcement and deterministic-merge rules.

**Answer:** [Read the detailed answer](../answers/08-snowflake-data-integrity-and-constraints-answers.md#q-sf-integ-001)
