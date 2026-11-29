# Snowflake Python Connector Integration — Interview Questions

<a id="q-sf-pyconn-001"></a>

## Q-SF-PYCONN-001 — Build a Secure, Reliable Python Connector Integration

**Difficulty:** Senior  
**Category:** Python application integration, authentication, binding, large results, and ambiguous failures  
**Question type:** Code review + design + failure analysis  
**Competencies:** Service authentication, connection lifecycle, safe SQL construction, bounded memory, timeout semantics, observability

**Scenario**

A scheduled Python service loads data into Snowflake. The current code:

~~~python
conn = snowflake.connector.connect(
    user="etl_svc", password=os.environ["SF_PASSWORD"], account="xy12345")

def load(table, name):
    cur = conn.cursor()
    cur.execute(f"INSERT INTO {table} VALUES ('{name}')")

def read_all(table):
    return pd.DataFrame(conn.cursor().execute(f"SELECT * FROM {table}").fetchall())

@retry(stop=stop_after_attempt(5))      # retries every exception
def merge_batch(sql):
    conn.cursor().execute(sql)
~~~

The service also has no query tag, never closes its connection, and fails intermittently with timeouts during large `MERGE` statements.

**Primary question**

Redesign the integration. Cover authentication, connection and session lifecycle, binding and identifier safety, transactions, large result handling, writes, timeouts and retries, observability, and testing. Explain what each choice protects against and where Python-level checks are not enough.

**Progressive follow-ups**

1. How should a non-interactive service authenticate to Snowflake today? Why is a password for a service user a poor choice, and how are credentials stored and rotated?
2. What is the connection lifecycle? Is a connection safe to share across threads? What state lives on the session rather than the cursor?
3. What is the difference between client-side and server-side binding in the connector? Which values can be bound, and which cannot? How do you handle a table name from configuration?
4. Is autocommit on or off by default? How do you run multi-statement work atomically, and what does DDL do to an open transaction?
5. You must read 200 million rows. Compare `fetchall`, iterating a cursor, `fetchmany`, and `fetch_pandas_batches`. What changes in memory use and in data types?
6. Compare `executemany` inserts, `write_pandas`, and staged files with `COPY INTO` for writing. When is each appropriate?
7. A `MERGE` times out on the client. What do you know, and what do you not know? How do you find out what happened, including when the response (and so the query ID) never arrived?
8. When should the client submit work asynchronously, and how do you cancel a statement on shutdown?
9. Which errors are retryable? How does the connector's own retry behavior interact with your decorator and the orchestrator's retries?
10. How do query tags, query IDs, and structured logs let someone attribute cost and debug a failure?
11. How would you test this module without Snowflake, and what requires a real account?

**Challenge prompts**

- "The table name comes from our own config, so the f-string is safe." Respond.
- "We retry five times, so transient failures are handled." Describe a sequence that duplicates data.
- A pandas fetch returns floats for a `NUMBER(18,2)` money column. Why, and what do you do?
- CI runs on pull requests from forks. How are Snowflake credentials protected?

**Related existing questions:** [Q-PY-FWK-001](../../01-python/questions/03-python-framework-engineering.md#q-py-fwk-001), [Q-SF-FWK-001](../questions/02-snowflake-framework-engineering.md#q-sf-fwk-001), [Q-PY-ENG-001](../../01-python/questions/01-advanced-python-and-testing.md#q-py-eng-001). This question is the focused Python Connector contribution listed in the Snowflake roadmap.

**Answer:** [Read the detailed answer](../answers/10-snowflake-python-connector-answers.md#q-sf-pyconn-001)
