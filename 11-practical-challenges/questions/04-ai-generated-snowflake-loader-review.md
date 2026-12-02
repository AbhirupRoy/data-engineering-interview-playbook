# Review an AI-Generated Snowflake Loader — Interview Questions

<a id="q-practical-sf-001"></a>

## Q-PRACTICAL-SF-001 — Review and Repair an AI-Generated Snowflake Loader Before Merge

**Difficulty:** Senior  
**Category:** Code review, security, correctness, performance, and testability  
**Question type:** Hands-on review exercise followed by repair  
**Competencies:** Prioritizing findings, secure SQL construction, deterministic MERGE, resource lifecycle, test design, independent verification of generated code

**Scenario**

A teammate generated the following function with an AI assistant, and the unit tests the assistant also wrote pass. They want to merge it today.

~~~python
import snowflake.connector

def load_customers(table_name, rows):
    conn = snowflake.connector.connect(
        user="EXAMPLE_ONLY", password="EXAMPLE_ONLY_NOT_A_REAL_PASSWORD",
        account="xy12345", role="ACCOUNTADMIN"
    )
    cur = conn.cursor()
    cur.execute(f"CREATE OR REPLACE TABLE {table_name}_stage (id INT, name STRING)")
    for r in rows:
        cur.execute(f"INSERT INTO {table_name}_stage VALUES ({r['id']}, '{r['name']}')")
    cur.execute(f"MERGE INTO {table_name} t USING {table_name}_stage s ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET name = s.name "
                "WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.name)")
    return cur.fetchall()
~~~

`rows` is a list of dictionaries with `id`, `name`, and `source_seq` (a per-customer version number; higher is newer). It may contain several versions of the same customer.

**Primary question**

Review this change. List every problem you find, in the order you would raise them, and explain the consequence of each. Then write a corrected version and the tests that prove the fixes.

**Progressive follow-ups**

1. Which problems are security issues, which are correctness issues, and which are performance or maintainability issues? Which do you block on?
2. What exactly happens when `name` is `O'Brien`? When `table_name` is `customers; DROP TABLE payroll`?
3. Two concurrent runs of this function for the same table: what happens?
4. The source contains two rows for one customer. What does the `MERGE` do, and what must you decide before fixing it?
5. What does `cur.fetchall()` return after a `MERGE`, and what should the function report?
6. Where should credentials, role, and warehouse come from?
7. How would you restructure the function so it is testable without Snowflake? What can and cannot be tested that way?
8. The input grows to ten million rows. How does the write path change?
9. How does the unit test the assistant produced probably look, and why does it pass despite these defects?

**Challenge prompts**

- Find the issue that *only* shows up on the second run.
- Replace `CREATE OR REPLACE` with `CREATE TABLE IF NOT EXISTS`. Does that fix the concurrency problem? Why or why not?
- You are told to keep the function signature. What must you still change?

**Related existing questions:** [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001), [Q-SF-INTEG-001](../../04-snowflake/questions/08-snowflake-data-integrity-and-constraints.md#q-sf-integ-001), [Q-PY-FWK-001](../../01-python/questions/03-python-framework-engineering.md#q-py-fwk-001) (a different code-review prompt), [Q-PRACTICAL-DE-002](01-practical-data-engineering.md#q-practical-de-002) (a PySpark review).

**Answer:** [Read the detailed answer](../answers/04-ai-generated-snowflake-loader-review-answers.md#q-practical-sf-001)
