# Snowflake Data Protection and Recovery — Detailed Answers

<a id="q-sf-rec-001"></a>

## Q-SF-REC-001 — Recover Data and Objects with Time Travel, Fail-safe, and Zero-Copy Cloning

[Back to question](../questions/03-snowflake-data-protection-and-recovery.md#q-sf-rec-001)

### 1. What the question is testing

This question tests whether a candidate understands the difference between:

- Querying or reconstructing a previous data state.
- Restoring an object that was dropped.
- Creating an isolated working copy of current or historical data.
- Recovering data after the normal Time Travel window has expired.
- Protecting a workload against account, region, or operational disasters.

These are related capabilities, but they are not interchangeable. A strong engineer first identifies the failure mode, the relevant object type, the time of the incident, the effective retention window, and the required recovery point. They preserve evidence and validate a candidate recovery before replacing production data.

### 2. Time Travel: historical data access

Snowflake Time Travel makes historical data available within an object's configured retention period. It supports:

- Querying data as it existed at a prior timestamp, offset, or statement boundary.
- Creating a table, schema, or database clone from a historical point.
- Restoring supported dropped objects with UNDROP.

The standard retention period is one day. Permanent databases, schemas, and tables can be configured for up to 90 days with Enterprise Edition or higher. Standard Edition supports up to one day. Temporary and transient objects have different restrictions and do not receive Fail-safe protection.

The retention clock for a particular historical version begins when that version is changed or the object is dropped. It is not simply measured from the original table creation time.

Example: query a previous table state by timestamp:

~~~sql
SELECT *
FROM PROD.ANALYTICS.ORDERS
AT (TIMESTAMP => '2026-11-27 14:30:00'::TIMESTAMP_LTZ);
~~~

A statement boundary is often more reliable than estimating a timestamp when investigating a known bad statement. Use BEFORE to inspect the state immediately before the identified statement:

~~~sql
SELECT *
FROM PROD.ANALYTICS.ORDERS
BEFORE (STATEMENT => '<destructive_query_id>');
~~~

AT and BEFORE are not synonyms. AT selects the state at the specified point; BEFORE selects the state immediately preceding the specified statement or point. Be explicit about the boundary required by the incident.

Historical queries use the current table or view schema. A historical data snapshot does not imply that an earlier schema definition is automatically restored with it. This matters when columns have been renamed, dropped, or changed after the target point in time.

### 3. Recovering from an accidental UPDATE, DELETE, TRUNCATE, or bad MERGE

Do not immediately run CREATE OR REPLACE against the production table. First identify the failed statement and preserve a separate recovery candidate.

A typical incident workflow:

1. Find the query ID, query text, execution time, executing role, and affected object from query history or the incident record.
2. Confirm the table's effective Time Travel retention and that the required point is still available.
3. Query the historical state or create a separate clone.
4. Compare the candidate recovery data with the current production table.
5. Determine whether only affected rows need repair or whether a complete table replacement is justified.
6. Validate keys, row counts, aggregates, constraints, downstream dependencies, and access grants.
7. Apply the repair through a reviewed change, then reconcile and document it.

Create a recovery clone immediately before the faulty statement:

~~~sql
CREATE TABLE RECOVERY.ORDERS_BEFORE_INCIDENT
CLONE PROD.ANALYTICS.ORDERS
BEFORE (STATEMENT => '<destructive_query_id>');
~~~

This produces an independently addressable table object for investigation while initially sharing unchanged storage with the source. It does not overwrite production.

For a targeted repair, compare the current and recovered data using a stable business key and explicit column list. For example, inspect records that differ:

~~~sql
SELECT order_id, status, amount
FROM PROD.ANALYTICS.ORDERS
MINUS
SELECT order_id, status, amount
FROM RECOVERY.ORDERS_BEFORE_INCIDENT;
~~~

The reverse comparison is also required if the goal is to find differences in both directions. MINUS compares complete selected rows; it is not a substitute for a key-based reconciliation when duplicate rows or business-key semantics matter.

A candidate may propose inserting old rows back into production. That is not automatically safe: the affected keys may have received legitimate new changes after the incident. Define the repair scope, compare version/timestamp fields, and avoid restoring stale values over valid newer data. For large repairs, use a staged, key-based MERGE with explicit conflict rules and an auditable repair batch.

### 4. Recovering a dropped table with UNDROP

If a supported table was dropped within its Time Travel retention period, use UNDROP:

~~~sql
UNDROP TABLE PROD.ANALYTICS.ORDERS;
~~~

UNDROP restores the dropped object in place to its most recent state before the DROP. It is not the same as creating a new table from a historical SELECT.

Important operational details:

- If an object with the same name already exists, UNDROP fails. Rename or otherwise resolve the collision before attempting restoration.
- If multiple dropped versions share a name, identify the intended object. Snowflake exposes dropped-object history, and supported UNDROP syntax can use the system-generated object identifier with IDENTIFIER().
- The object must still be within its applicable Time Travel retention period.
- Required ownership and creation privileges must be available.
- UNDROP does not restore every kind of object; for example, hybrid tables cannot be undropped.

Example of inspecting dropped table history:

~~~sql
SHOW TABLES HISTORY LIKE 'ORDERS' IN SCHEMA PROD.ANALYTICS;
~~~

Review the returned creation/deletion timestamps and object identity before restoring. Do not assume the newest dropped object is always the one intended by the incident.

A name collision example:

~~~sql
ALTER TABLE PROD.ANALYTICS.ORDERS
RENAME TO ORDERS_CREATED_AFTER_DROP;

UNDROP TABLE PROD.ANALYTICS.ORDERS;
~~~

The rename is only an illustration. Before changing names, check dependencies, grants, application references, and whether the replacement table contains valid writes that must be preserved.

### 5. Retention configuration and object types

Retention is controlled by DATA_RETENTION_TIME_IN_DAYS. It can be set at account, database, schema, and table levels, subject to edition and object-type limits. Database/schema settings are inherited by subsequently created child objects unless overridden. The account-level MIN_DATA_RETENTION_TIME_IN_DAYS parameter can enforce a minimum; when configured, the effective period is the greater of the object's DATA_RETENTION_TIME_IN_DAYS and the account minimum.

Illustrative table definition:

~~~sql
CREATE TABLE PROD.ANALYTICS.ORDERS (
    ORDER_ID NUMBER,
    STATUS STRING,
    AMOUNT NUMBER(18,2),
    UPDATED_AT TIMESTAMP_LTZ
)
DATA_RETENTION_TIME_IN_DAYS = 1;
~~~

Inspect the configured parameter and effective object metadata rather than assuming that the account default applies:

~~~sql
SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS'
IN TABLE PROD.ANALYTICS.ORDERS;

SHOW TABLES HISTORY LIKE 'ORDERS'
IN SCHEMA PROD.ANALYTICS;
~~~

Key distinctions:

| Object type | Time Travel | Fail-safe |
|---|---|---|
| Permanent table | 0–1 day on Standard; up to 90 days on Enterprise+ | 7 days |
| Transient table | 0–1 day | None |
| Temporary table | Up to 1 day, subject to session lifetime | None |

The table is a simplified interview summary; check current edition and object-specific parameter rules before setting retention. Setting retention to zero can remove the ability to query, clone, or undrop historical data. Do not reduce retention solely to save storage without an explicit recovery and data-governance decision.

### 6. Fail-safe is not an extension of user-accessible Time Travel

Fail-safe is a separate, non-configurable seven-day period after Time Travel ends for eligible permanent data. It is intended for Snowflake-managed recovery after extreme operational failures.

It is not:

- A SQL-accessible historical query window.
- A user-managed backup or clone source.
- A routine way to recover a table after the Time Travel period.
- A replacement for tested backup, replication, or disaster-recovery plans.

Customers cannot query Fail-safe data or issue an UNDROP against it. If all normal recovery options have been exhausted and the incident meets the purpose of Fail-safe, contact Snowflake Support. Recovery is best-effort and can take hours or days; it is not a guaranteed self-service restore.

Transient and temporary tables have no Fail-safe period. If their Time Travel window expires, the data is not recoverable through Fail-safe. This is an important reason not to use transient tables for data that requires this additional recovery protection.

### 7. Zero-copy cloning: what is and is not copied

A clone creates a new logical object that initially references the same underlying micro-partitions as its source. Unchanged data is shared. When either source or clone is modified, Snowflake stores the changed data separately; the two objects then diverge.

Example:

~~~sql
CREATE TABLE DEV.ANALYTICS.ORDERS_TEST
CLONE PROD.ANALYTICS.ORDERS;
~~~

Historical clone:

~~~sql
CREATE TABLE DEV.ANALYTICS.ORDERS_AS_OF_YESTERDAY
CLONE PROD.ANALYTICS.ORDERS
AT (OFFSET => -86400);
~~~

The exact historical point must still be within the source object's Time Travel retention. A zero-copy clone is not a permanently free physical backup. Storage can increase as either copy changes and as historical data is retained. Warehouse compute is still required to query and transform the clone.

Cloning considerations that experienced candidates should know:

- Cloned database/schema containers do not simply inherit every grant on the container itself. Child-object grants and COPY GRANTS behavior need deliberate review.
- Tasks in a cloned database or schema are suspended by default; inspect and resume only the intended tasks.
- Unconsumed records in cloned streams are not a second independent queue copy that can safely be consumed as though the original stream offset had been duplicated.
- Internal stage files are not copied as ordinary table data. Table stages in a database/schema clone are empty; internal named stages require the relevant cloning option.
- Pipes, external stages, policies, sequences, foreign keys, and other dependencies have object-specific clone behavior. Verify them rather than assuming a complete environment copy.
- Time Travel clones have limitations for certain object types, including external tables and internal stages. Time Travel schema cloning has specific task behavior.

A clone is useful for development, testing, forensic analysis, and controlled recovery. It is not by itself a complete environment clone or a disaster-recovery architecture.

### 8. Recovery strategy by incident type

| Incident | First recovery option | Key caution |
|---|---|---|
| Bad UPDATE/DELETE/MERGE | Query historical state or clone BEFORE the statement | Preserve valid post-incident writes |
| Accidental TRUNCATE | Historical query/clone at the pre-TRUNCATE point | Validate the complete affected dataset |
| Accidental DROP TABLE | UNDROP TABLE | Resolve same-name collision and identify the correct dropped version |
| Accidental DROP SCHEMA/DATABASE | UNDROP the container if still eligible | Check child-object retention and dependencies |
| Historical point older than Time Travel | Fail-safe support escalation only for qualifying extreme failures | Not user-queryable or guaranteed |
| Region/account outage | Replication/failover and tested DR runbook | Time Travel is not cross-region disaster recovery |

For schema/database point-in-time clones, child objects may have different retention periods. A parent can still exist in Time Travel while a child table's older historical data has already expired. Snowflake provides IGNORE TABLES WITH INSUFFICIENT DATA RETENTION for supported database/schema clone scenarios, but skipping children must be an explicit completeness decision—not a way to claim a full recovery.

### 9. Storage cost, monitoring, and governance

Historical data and divergent clone data can contribute to storage consumption. Monitor storage metrics and the retention settings of high-volume tables. The TABLE_STORAGE_METRICS view exposes active, Time Travel, Fail-safe, and clone-related storage measurements, subject to the view's semantics and visibility.

A practical governance approach:

- Classify tables by business criticality and reconstructability.
- Define retention based on recovery objectives, not a blanket maximum.
- Use permanent tables for data that requires Fail-safe protection; use transient only when the loss/reconstruction trade-off is accepted.
- Review object-level overrides and inherited settings.
- Monitor historical and clone storage growth.
- Restrict who can drop or replace production objects; use least privilege and approval for destructive DDL.
- Keep incident query IDs, timestamps, recovery point, operator, validation results, and repair batch IDs.
- Test recovery in a non-production schema on a recurring basis.
- Protect clones with appropriate access controls because they can expose production data to development roles.

### 10. Testing and failure-injection exercise

A useful non-production exercise:

1. Create a permanent table with a known retention setting and insert a small deterministic dataset.
2. Record the query ID for a controlled UPDATE or DELETE.
3. Run a historical SELECT using BEFORE (STATEMENT => query_id).
4. Create a recovery clone at the same point.
5. Compare the clone to the expected pre-change dataset.
6. Drop the table and restore it with UNDROP.
7. Repeat with a same-name collision and document the safe resolution.
8. Create a transient table and compare its recovery behavior after its Time Travel window.
9. Create a schema clone containing a task and stream; inspect task suspension and stream behavior before enabling anything.
10. Measure storage before and after modifying the source and clone.

Tests should verify data equality, object identity, grants, dependencies, and application behavior—not only that a SQL command returned success. Never run destructive recovery exercises against production.

### 11. Evaluation signals

- **Weak:** Says Fail-safe is a user-accessible seven-day extension of Time Travel; says zero-copy means no storage cost; assumes UNDROP works indefinitely.
- **Competent:** Knows how to query historical data, clone a table, and undrop a dropped table within retention.
- **Strong:** Uses query IDs and BEFORE boundaries, checks retention and object type, preserves a recovery candidate, handles name collisions, and validates downstream effects.
- **Exceptional:** Designs recovery objectives, retention governance, clone isolation, privilege controls, storage monitoring, incident evidence, and tested cross-region/account DR separately from Time Travel.

**Red flags:** immediately replacing production from an unvalidated clone; using Fail-safe as a normal backup; assuming all schema children have equal retention; cloning production data into a broadly accessible development environment; and claiming a zero-copy clone is a complete backup.

### 12. Authoritative references

- [Understanding and using Time Travel](https://docs.snowflake.com/en/user-guide/data-time-travel)
- [Understanding and viewing Fail-safe](https://docs.snowflake.com/en/user-guide/data-failsafe)
- [CREATE … CLONE reference](https://docs.snowflake.com/en/sql-reference/sql/create-clone)
- [Cloning considerations](https://docs.snowflake.com/en/user-guide/object-clone)
- [UNDROP TABLE reference](https://docs.snowflake.com/en/sql-reference/sql/undrop-table)
- [TABLE_STORAGE_METRICS view](https://docs.snowflake.com/en/sql-reference/account-usage/table_storage_metrics)
- [Temporary and transient tables](https://docs.snowflake.com/en/user-guide/tables-temp-transient)

---

## Progressive follow-up answers

These answers follow the numbering in the [data protection and recovery question](../questions/03-snowflake-data-protection-and-recovery.md).

<a id="q-sf-rec-001-follow-ups"></a>

### Q-SF-REC-001 — Follow-up answers

1. **What Time Travel preserves; AT versus BEFORE:** Time Travel preserves historical object data/metadata within the configured retention period so supported queries, clones, and UNDROP operations can refer to a past state. AT is inclusive of the specified point/statement boundary; BEFORE selects the state immediately before the specified point. Use the exact statement/query ID when recovering from a known destructive operation and validate boundary semantics.
2. **Find destructive statement and recover:** Search Query History by object, time window, user/role, query text, and query ID; correlate with task/orchestrator logs. Query the table at the point immediately before the destructive statement or clone it using the statement/time reference. Validate the recovered copy before swapping/replacing production; preserve the damaged state for investigation.
3. **Recover a dropped table:** Use UNDROP TABLE within the Time Travel retention window. If a new object has the same name, rename or otherwise preserve the new object first, then recover the dropped object under a non-conflicting name and validate dependencies/grants before cutover. Confirm object identity, not only its name.
4. **Default and maximum retention:** The standard default is generally one day. Standard Edition supports up to one day for permanent objects; Enterprise Edition and higher can configure permanent databases/schemas/tables up to 90 days. Transient and temporary objects are limited to one day; retention can be zero where permitted. Effective settings can inherit/override at account, database, schema, and table levels, and account-level minimum-retention policy can affect the effective value. Verify current edition, object type, and effective parameters rather than quoting one maximum for every object.
5. **Fail-safe:** Fail-safe is a non-configurable seven-day, best-effort Snowflake-managed recovery period after Time Travel expires. It is intended for exceptional recovery by Snowflake, not routine user access. A data engineer cannot query it, clone from it, or treat it as a normal backup/restore interface.
6. **Why clone is storage-efficient:** A zero-copy clone initially shares underlying micro-partition data rather than physically copying all bytes. Storage grows as either source or clone changes and new/changed data must be retained independently, including retained historical data according to lifecycle/retention rules. Monitor storage and avoid treating clones as permanently free.
7. **Cloned dependent objects:** Cloning copies supported object definitions/data according to object type and clone semantics, but not every dependency or external integration behaves as a fully independent copy. Review grants, tasks (including historical-clone caveats), streams and their offsets/unconsumed data, stages, pipes/integrations, dynamic tables, external objects, and ownership. Some objects are not cloned or have special restrictions; explicitly inventory and test dependencies needed in the clone.
8. **Recover subset without overwriting valid changes:** Create a historical clone or query the historical state into a recovery staging table. Identify affected business keys and compare current versus historical values; merge only corrected columns/rows using keys and version predicates so post-incident valid changes are preserved. Keep an audit of restored keys and reconcile.
9. **Test, monitor, cost, prevent:** Run recovery drills on clones, test statement-based AT/BEFORE and UNDROP, verify grants/dependencies, and document RPO/RTO. Monitor effective retention and storage categories (active, Time Travel, Fail-safe, clone growth); estimate cost of retained changed data and recovery operations. Add least-privilege DDL roles, approvals, query/audit alerts, and protected deployment practices.
10. **When insufficient:** Time Travel/cloning are same-account object recovery capabilities within retention, not a full cross-region/account DR strategy. Add replication/failover groups or database replication where supported, cross-region/account recovery design, independent backups/exports where appropriate, tested failover procedures, identity/network/secret readiness, and documented RPO/RTO. Test the complete recovery path, not just data replication.

**Version-sensitive notes:** Current Snowflake documentation distinguishes object types and clone behavior; historical cloning has child-object retention constraints, and some objects such as tasks, pipes, stages, and streams have special handling. Verify current limitations before relying on a database/schema clone for operational recovery.
