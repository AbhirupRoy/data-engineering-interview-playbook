# Python Framework Engineering — Interview Questions

<a id="q-py-fwk-001"></a>

## Q-PY-FWK-001 — Design, Test, and Operate a Reusable Python Data Engineering Framework

**Difficulty:** Senior / Staff  
**Category:** Python architecture, packaging, reliability, concurrency, and testing  
**Question type:** Progressive design, code review, and test strategy

**Scenario**

A central team maintains a Python framework used by application teams to move data from databases and APIs through object storage into Snowflake. It is metadata-driven, processes thousands of entities, and needs parallel execution, retries, audit, and controlled upgrades. Teams should configure supported behavior without copying framework internals or injecting arbitrary executable code.

**Primary question**

Design the Python project and runtime architecture from repository creation through production release. Explain package boundaries, dependency management, infrastructure interfaces, bounded execution, testing, and compatibility.

**Progressive interview sequence**

1. What repository layout, pyproject configuration, supported Python range, environment strategy, and build process would you establish before implementing business logic?
2. Separate metadata/configuration, orchestration, source adapters, storage, Snowflake access, validation, audit, and CLI. Which layer owns each responsibility?
3. A function creates a Snowflake connection internally. Why does that complicate testing and lifecycle management? How would you inject a client or repository?
4. Which behaviors belong in metadata, and which must remain controlled code? How do you validate metadata and prevent arbitrary SQL or unsafe identifiers?
5. Framework v8 requires a dependency incompatible with an application's direct dependency. How do you diagnose and resolve the conflict?
6. Two thousand entities are ready. How do you choose threads, processes, or asyncio, and bound submissions, connections, API rates, and sink concurrency?
7. Which exceptions are retryable? Design backoff, jitter, timeouts, cancellation, and permanent/transient failure handling.
8. What context must logs carry? How do run IDs, correlation IDs, metrics, and traces work under concurrency?
9. What can be unit-tested without Snowflake or S3? What does a mock prove, and what does it not prove?
10. Design a deterministic integration test using real Python code and controlled S3/Snowflake resources. Cover setup, isolation, assertions, cleanup, retries, and failure injection.
11. What should CI validate from a clean checkout? How do you test the actual build artifact?
12. One hundred teams consume v7 and you need v9. How do you measure adoption, deprecate safely, and retire v7?
13. Generated code passes unit tests. What additional evidence do you require before accepting it?

**Code-review prompt**

~~~python
def load_data(df, table):
    conn = create_snowflake_connection()
    try:
        df.write.mode("overwrite").saveAsTable(table)
        conn.cursor().execute(f"INSERT INTO {table}_AUDIT VALUES ('SUCCESS')")
    except Exception:
        logger.error("Load failed")
~~~

Identify correctness, security, testability, observability, resource-lifecycle, and recovery problems. Do not assume changing overwrite to append is a complete fix.

**Answer:** [Read the detailed answer](../answers/03-python-framework-engineering-answers.md#q-py-fwk-001)

<a id="q-py-fwk-002"></a>

## Q-PY-FWK-002 — Decide What Belongs in Configuration, What Belongs in Code, and When an Abstraction Is Not Worth Its Cost

**Difficulty:** Senior / Staff  
**Category:** Framework design, abstraction judgment, and extensibility  
**Question type:** Design critique + code review  
**Competencies:** Config versus code boundaries, thin infrastructure wrappers, plugin extension points, spotting over-engineering

**Scenario**

A platform team's YAML-driven ingestion framework has grown conditionals, string templating, a `python_expression` field, and ordering rules between steps. Adding a new source still requires a framework change. The Snowflake wrapper class hides SQL behind fourteen methods such as `upsert()` and `smart_load()`. An AI assistant that contributes to the repository keeps proposing new base classes, factories, and "manager" classes with a single implementation.

**Primary question**

Decide what belongs in configuration and what belongs in code. Explain the signs that configuration has become a poor programming language, how you would design extension points, what a Snowflake connector wrapper should and should not own, and how you would review generated abstractions.

**Progressive follow-ups**

1. Config-driven or code-driven: which questions does each answer well? Name signs that YAML has turned into a programming language and the cost of each (debugging, testing, versioning, security).
2. Which decisions belong in metadata (the *what*) and which in code (the *how*)? What is a safe extension point for behavior metadata cannot express?
3. How do you validate configuration: schema, versioning, unknown keys, dry run or plan output, and CI linting?
4. Should you wrap the Snowflake connector in your own class? What should the wrapper own, and what must it not hide?
5. What test does an abstraction have to pass before you accept it?
6. List the smells of an over-abstracted, generated design and how you would respond in review.
7. Compare plugin registration, inheritance, and structural protocols as extension mechanisms.
8. How do you retire unused configuration options and extension points over time?

**Challenge prompts**

- A team asks for `condition: "amount > 100 and region == 'EU'"` in YAML. What do you answer, and what do you offer instead?
- The wrapper's `upsert()` generates `MERGE` SQL from a dictionary. What do reviewers lose?
- Two data sources share 70% of their logic. Do you create a base class?

**Related existing questions:** [Q-PY-FWK-001](#q-py-fwk-001) (framework architecture and testing), [Q-PY-ADV-004](../questions/02-python-duck-typing.md#q-py-adv-004) (structural contracts), [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001) (connector wrapper responsibilities). This question is about design judgment rather than package layout or concurrency.

**Answer:** [Read the detailed answer](../answers/03-python-framework-engineering-answers.md#q-py-fwk-002)
