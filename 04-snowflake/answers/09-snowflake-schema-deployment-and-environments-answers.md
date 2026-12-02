# Snowflake Schema Deployment and Environments — Detailed Answers

<a id="q-sf-deploy-001"></a>

## Q-SF-DEPLOY-001 — Deploy Snowflake Schema Changes Safely: Migrations, CREATE OR REPLACE, and Environment Promotion

[Back to question](../questions/09-snowflake-schema-deployment-and-environments.md#q-sf-deploy-001)

### 1. What this tests

Whether the candidate has deployed to a shared warehouse that other teams depend on. `CREATE OR REPLACE` looks idempotent and works in an empty development database, so people who have not shipped stateful changes recommend it. A strong candidate knows that it replaces the object, not the contents in place, and designs deployment around that.

### 2. What CREATE OR REPLACE does

For a table, `CREATE OR REPLACE` is equivalent to dropping the existing table and creating a new one with the same name in a single atomic operation. Consequences:

| Aspect | Effect |
|---|---|
| Data | The new table is created from your definition; existing rows are not carried over unless you create it from a query |
| Old object | Retained in Time Travel as a dropped table (and consuming storage), not modified in place |
| History | The new table starts a new history. Snowflake documents that recreating a table drops its history, which makes any stream on the table stale; a stale stream is unreadable |
| Grants | Historically, privileges on the old table are not carried over unless `COPY GRANTS` is specified; the new table receives only what future grants and the grant defaults provide. See the version note below |
| Dependent objects | Streams become stale; tasks, views, and procedures that reference the name keep running but may fail or return different results if columns changed; verify pipes, dynamic tables, and policies per object type |

**Version note on grants.** Snowflake has published a behavior-change bundle (2026_08, BCR-2433) that makes `COPY GRANTS` the default for `CREATE OR REPLACE` on existing objects and adds an `IGNORE GRANTS` clause to opt out. Whether it is enabled depends on the account's bundle status. A deployment script must not depend on the default in either direction: state the intent explicitly (`COPY GRANTS` or `IGNORE GRANTS` plus explicit grants as code) and test in a clone. Check the current [bundle documentation](https://docs.snowflake.com/en/release-notes/bcr-bundles/2026_08/bcr-2433) before relying on any of this.

The four symptoms in the scenario follow directly: lost BI access (grants), a dead stream (history dropped), missing history on the new object, and a task failing against a table whose shape or stream changed.

### 3. Where it is appropriate

| Object | Use `CREATE OR REPLACE`? |
|---|---|
| Views, secure views | Yes, with `COPY GRANTS` stated explicitly |
| UDFs, stored procedures | Usually yes, with attention to grants |
| Tables that are fully rebuilt and not read during the rebuild | Possible, but prefer build-and-swap |
| Tables holding state, loaded incrementally, or read by streams | No |
| Pipes | Dangerous: recreating drops load metadata (see [Q-SF-LOAD-001](../questions/04-snowflake-ingestion-patterns.md#q-sf-load-001)) |

### 4. Safer ways to change a table

| Need | Mechanism | Notes |
|---|---|---|
| Add a column | `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | Metadata change; existing rows read NULL (or the default) |
| Rename | `ALTER TABLE ... RENAME` / `RENAME COLUMN` | Breaks consumers that use the old name; see expand and contract |
| Rebuild with new structure | Build `T_NEW` from a query, validate, then `ALTER TABLE T SWAP WITH T_NEW` | Names swap atomically; verify how grants, streams, and policies behave for your object types in a rehearsal |
| Rehearse a change | Zero-copy clone, apply the migration, run tests | Cheap; see [Q-SF-REC-001](../questions/03-snowflake-data-protection-and-recovery.md#q-sf-rec-001) for clone cost and dependency behavior |

### 5. Versioned migrations

Treat schema as code. A migration tool (for example schemachange, or Terraform or dbt for the objects they suit) should:

- apply ordered, immutable, reviewed scripts from version control, by CI, never by hand;
- record applied versions and checksums in a change-history table so reruns skip what is done and drift or edited history is detected;
- distinguish **versioned** scripts (run once, in order, for structural change), **repeatable** scripts (rerun when their content changes, for views and procedures), and **always** scripts (every deployment, for example reapplying grants);
- write idempotent statements where practical (`IF NOT EXISTS` forms) so a partial failure can be resumed;
- support a dry run or plan output.

Illustrative versioned script:

~~~sql
-- V2026.11.2__add_customer_segment.sql
ALTER TABLE SALES.CUSTOMER ADD COLUMN IF NOT EXISTS SEGMENT VARCHAR;
~~~

### 6. Changing a table that is live: expand and contract

1. **Expand:** add the new nullable column (or a column with a default) without removing anything.
2. **Deploy writers** that populate both old and new structure; backfill existing rows in bounded batches.
3. **Migrate readers** to the new column and verify by usage.
4. **Contract:** after a deprecation window, enforce `NOT NULL` once validated, and drop the old column.

Renaming is the same pattern: add the new name, dual-write, move readers, then drop the old one. Rolling forward in small compatible steps is safer than one breaking change.

### 7. What "rollback" means

DDL statements commit implicitly, so a failed multi-statement deployment cannot be rolled back as a single transaction. Realistic options:

- **Forward fix:** correct and rerun an idempotent migration.
- **Restore:** use Time Travel or a clone taken before deployment (a pre-deployment clone of the affected schema is cheap insurance).
- **Reverse migration:** a tested script that undoes an additive change.
- **State check:** the change-history table plus a comparison of actual objects with the expected definition tells you what is applied.

Test the recovery path on a clone before it is needed.

### 8. Environments and drift

- Separate databases (or accounts) per environment, parameterized in code so the same scripts target `DEV_`, `TEST_`, or `PROD_` objects.
- Promotion by CI from version control through test to production; production deploys use a dedicated deployment role with only the privileges required, not `ACCOUNTADMIN`.
- Roles per environment so a dev credential cannot touch production.
- Drift detection: compare object definitions between environments (for example `INFORMATION_SCHEMA` metadata or `GET_DDL` output) as a scheduled check and before release.

### 9. Production-like data without exposure

A clone is a fast, storage-efficient copy, which means it is also a fast, complete copy of personal data. Safer patterns:

- Clone into a restricted database, apply masking (or row access) policies or transform sensitive columns, then grant developers access to the protected version.
- Verify by querying as the developer role and checking the output; do not assume access controls on a clone match your intent.
- Prefer synthetic or sampled data when production shape is not required.
- Remember clones diverge and accrue storage as they change; schedule their removal.

### 10. Post-deployment checks

For every object that touches the changed tables: confirm streams are not stale and return data, tasks run successfully, pipes and dynamic tables still refresh, views compile, and grants match the expected set. A post-deployment smoke suite that queries as each consumer role catches access regressions that DDL success does not.

<a id="q-sf-deploy-001-follow-ups"></a>

### Q-SF-DEPLOY-001 — Follow-up answers

1. **CREATE OR REPLACE TABLE:** From the user's perspective it atomically replaces the named object with a newly created object, rather than incrementally altering the old table. The old object enters Time Travel according to retention; its grants and object identity/dependencies can be affected, and Streams on the replaced object can become stale. Atomic statement execution does not make it a safe state-preserving migration.
2. **COPY GRANTS and defaults:** COPY GRANTS copies grants from the replaced object as supported by the statement; without it, replacement grant behavior follows Snowflake's documented semantics and can be affected by behavior-change bundles. Write deployment DDL explicitly with the intended grant clause/ownership model and test it; never rely on an account's changing default.
3. **Where CREATE OR REPLACE is appropriate:** It can be suitable for stateless/reproducible objects such as views, procedures, and functions when dependencies/grants are managed explicitly. Avoid it for stateful tables, streams, tasks, pipes, and other objects where identity, history, offsets, or operational state matter; check object-specific semantics.
4. **ALTER, rename, CTAS+SWAP, clone:** ALTER TABLE is best for supported additive/in-place changes that preserve table identity. Rename is useful for controlled cutover but affects dependent references and must be tested. CTAS plus SWAP can stage a rebuilt table and switch names efficiently, but object identity, grants, streams, constraints, and dependencies require careful validation. A clone is useful for rehearsal/recovery without initially copying all data, but it is not a privacy boundary and diverges in storage as changes occur.
5. **Versioned migrations:** Store ordered immutable migrations with version/checksum, description, applied timestamp, deployment identity, and outcome in a migration ledger. Versioned migrations run once in order; repeatable scripts rerun when their checksum/content changes; always-run scripts execute every deployment and must be safe/idempotent. Make each step observable and resumable because DDL is not one encompassing transaction.
6. **NOT NULL/rename on live table:** Use expand-and-contract: add a nullable column, dual-write or backfill in bounded batches, validate completeness, migrate readers, then enforce NOT NULL and remove old fields after a deprecation period. For rename, add the replacement column, dual-write, backfill, switch consumers, then drop the old name after verification.
7. **DDL rollback:** DDL commonly commits implicitly, so a multi-statement deployment cannot be rolled back as one DML transaction. Recovery means a forward fix, tested compensating migration, restore/clone/Time Travel where applicable, and inspection of the migration ledger plus actual object definitions. Test the rollback/recovery path on a clone.
8. **Environment strategy and drift:** Use separate databases or accounts with environment-specific configuration and roles. Promote the same version-controlled migration through DEV, TEST, and PROD using least-privilege deployment roles. Compare GET_DDL/metadata, grants, policies, and object properties to detect drift; do not rely on a one-off crawler/manual script.
9. **Production-like data safely:** A zero-copy clone initially exposes the same underlying data, including personal information. Restrict access, apply masking/row policies or transform sensitive columns before developer access, or use synthetic data. Test as the actual developer role and remove clones on schedule.
10. **Post-deployment dependencies:** Verify grants/ownership, views compile, streams are not stale and return expected changes, tasks resume/run, pipes load, Dynamic Tables refresh, procedures/consumers work, and downstream query roles retain access. Use smoke tests under each consumer role and compare data/control totals, not just DDL success.


### 12. Evaluation signals

- **Weak:** "`CREATE OR REPLACE` is the idempotent way to deploy."
- **Competent:** Knows grants and history are affected; uses `ALTER`.
- **Strong:** Uses versioned migrations with a change history, expand and contract, a pre-deployment clone, and post-deployment consumer-role smoke tests.
- **Exceptional:** Writes deployment so it is independent of version-dependent defaults, defines rollback realistically for non-transactional DDL, and protects personal data in cloned environments.

**Red flags:** `CREATE OR REPLACE` for incremental tables; hand-run production DDL; deployment as `ACCOUNTADMIN`; claiming DDL can be rolled back in a transaction; cloning production PII to development unchanged.

### 13. Interviewer calibration

Do not require a specific tool. Require that the candidate describe recording applied changes, ordering, and a rollback story. Version-sensitive behavior (grant defaults, `SWAP WITH` handling of dependent objects) should be re-verified against current Snowflake documentation.

### 14. References

- [CREATE TABLE](https://docs.snowflake.com/en/sql-reference/sql/create-table)
- [ALTER TABLE](https://docs.snowflake.com/en/sql-reference/sql/alter-table)
- [Behavior change BCR-2433: CREATE OR REPLACE grants](https://docs.snowflake.com/en/release-notes/bcr-bundles/2026_08/bcr-2433)

The SQL is illustrative and was not executed against a Snowflake account. The grant-default behavior was read from Snowflake's published documentation, which describes the change as dependent on bundle status.

---

## Challenge prompt answers

These responses map to the three challenge prompts in the [deployment question](../questions/09-snowflake-schema-deployment-and-environments.md).

<a id="q-sf-deploy-001-challenges"></a>

1. **CREATE OR REPLACE is idempotent:** Repeating it may recreate the same definition, but it can replace object identity/state and affect data, Time Travel history, grants, streams, and dependencies. Idempotent syntax does not mean safe state-preserving deployment.
2. **Migration fails halfway:** Inspect the migration ledger and actual object definitions/metadata; do not assume the whole script rolled back. Identify completed statements, validate dependencies and data state, then apply a forward fix or tested compensating migration. Make each migration step observable and safely resumable.
3. **CI as ACCOUNTADMIN:** Reject that design. Create a dedicated deployment role with only the object/database/schema privileges required for the migration. Separate ownership/administration from routine deployment and test grants in a non-production environment.

