# Snowflake Schema Deployment and Environments — Interview Questions

<a id="q-sf-deploy-001"></a>

## Q-SF-DEPLOY-001 — Deploy Snowflake Schema Changes Safely: Migrations, CREATE OR REPLACE, and Environment Promotion

**Difficulty:** Senior  
**Category:** Deployment, change management, environment strategy, and data protection  
**Question type:** Incident diagnosis + design  
**Competencies:** Object lifecycle semantics, versioned migrations, backward-compatible change, rollback realism, safe non-production data

**Scenario**

A team keeps development, test, and production "in sync" by running one deployment script made of `CREATE OR REPLACE TABLE ...` statements. After a release:

- BI roles lost access to several tables.
- A stream on one table stopped returning data.
- The history of a rebuilt table was gone from the new object.
- A task that depended on the table began failing.

Separately, developers ask for production-like data in development, but the data contains personal information.

**Primary question**

Explain what `CREATE OR REPLACE` actually does to a table and to objects that depend on it, and why it is dangerous as a deployment mechanism for stateful objects. Then design a safe way to change schemas and promote changes across environments, including rollback and non-production data.

**Progressive follow-ups**

1. What does `CREATE OR REPLACE TABLE` do internally, from the user's point of view? Is it atomic? What happens to the old table's data, grants, and any stream on it?
2. How do grants behave with and without `COPY GRANTS`? A recent platform behavior-change bundle alters the default; how should a deployment script be written so it does not depend on the account's default?
3. For which object types is `CREATE OR REPLACE` appropriate, and for which is it not?
4. Compare these ways to change a table: `ALTER TABLE ... ADD COLUMN`, rename, `CREATE TABLE AS SELECT` plus `SWAP WITH`, and clone for rehearsal. When would you use each?
5. How would you structure versioned migrations? What should a migration tool record, and how do versioned, repeatable, and always-run scripts differ?
6. How do you add a NOT NULL column, or rename a column, to a table that running pipelines are writing and dashboards are reading?
7. DDL is not transactional in the way DML is. What does "rollback" realistically mean for a failed deployment?
8. How do you organize development, test, and production environments, and how does the same code target different ones? How would you detect drift between environments?
9. How do you give developers production-like data without exposing personal data? Why is a clone alone not a privacy solution?
10. After deployment, which dependent objects (streams, tasks, pipes, dynamic tables, views) do you check, and how?

**Challenge prompts**

- "We use `CREATE OR REPLACE` so deployments are idempotent." What is idempotent about it, and what is lost?
- A migration adds a column and the deployment fails halfway. How do you find out what is applied?
- Someone wants the CI role to be `ACCOUNTADMIN` so deployments never fail on privileges. Respond.

**Related existing questions:** [Q-SF-REC-001](../questions/03-snowflake-data-protection-and-recovery.md#q-sf-rec-001) (Time Travel, UNDROP, cloning for recovery) and [Q-SF-LOAD-001](../questions/04-snowflake-ingestion-patterns.md#q-sf-load-001) (pipe recreation). This question covers deployment mechanics rather than recovery.

**Answer:** [Read the detailed answer](../answers/09-snowflake-schema-deployment-and-environments-answers.md#q-sf-deploy-001)
