# Advanced Python and Testing — Interview Questions

Questions consolidated from prior discussions on Python behavior, data-engineering applications, and testing.

<a id="q-py-adv-001"></a>

## Q-PY-ADV-001 — Mutable Default Arguments

**Difficulty:** Advanced  
**Category:** Python object model and function semantics  
**Question type:** Conceptual + code analysis

**Primary question**

Consider:

```python
def add_record(record, records=[]):
    records.append(record)
    return records
```

What happens when this function is called multiple times without explicitly passing `records`? Explain why, how Python evaluates defaults, and how you would correct the function.

**Follow-ups**

1. When exactly is a default argument expression evaluated?
2. Why does the list retain values across calls?
3. Would the same issue occur if a list were created inside an instance method such as `__init__`? Explain the difference between a local variable and a class-level mutable attribute.
4. When is shared mutable state intentional, and how should it be made explicit?
5. How would you write a test that exposes the defect?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-adv-001)

<a id="q-py-adv-002"></a>

## Q-PY-ADV-002 — Object References, Mutation, and Copying

**Difficulty:** Advanced  
**Category:** Python object model  
**Question type:** Code reasoning

**Primary question**

A function receives a dictionary, changes a nested list, and returns a shallow copy of the dictionary. Explain which changes are visible to the caller, how aliasing occurs, and when shallow versus deep copying is appropriate.

**Follow-ups**

1. What is the difference between rebinding a local variable and mutating the referenced object?
2. Why does `dict.copy()` not isolate nested dictionaries or lists?
3. What problems can `copy.deepcopy()` introduce for custom objects, handles, or large object graphs?
4. How would you design an API that avoids surprising mutation?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-adv-002)

<a id="q-py-adv-003"></a>

## Q-PY-ADV-003 — Iterators, Generators, and Memory

**Difficulty:** Advanced  
**Category:** Python iteration model  
**Question type:** Conceptual + implementation

**Primary question**

You must process several million records from an API or object store. Compare returning a list, returning an iterator, and implementing a generator. Explain memory use, execution timing, exception behavior, and resource cleanup.

**Follow-ups**

1. What makes an object an iterator?
2. Why is a generator usually single-pass?
3. What happens if a generator fails halfway through?
4. How would you ensure a file or network response is closed when iteration ends early?
5. When can generator-based code still consume unbounded memory?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-adv-003)

<a id="q-py-test-001"></a>

## Q-PY-TEST-001 — Unit Testing a Multi-API Ingestion Pipeline

**Difficulty:** Advanced  
**Category:** Testing and integration design  
**Question type:** Practical design

**Primary question**

A Python job fetches data from five APIs, transforms the responses, and loads the result into object storage. How would you design unit and integration tests so that failures can be isolated without making the test suite dependent on live APIs?

**Follow-ups**

1. Which components should be tested independently?
2. How would you test pagination, rate limits, partial failures, and retries?
3. How would you prove that the transformation is deterministic?
4. What belongs in an integration test rather than a unit test?
5. How would you test restartability and duplicate prevention?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-test-001)

<a id="q-py-test-002"></a>

## Q-PY-TEST-002 — Testing a Database Fetch Operation

**Difficulty:** Advanced  
**Category:** Python testing and dependency boundaries  
**Question type:** Practical testing

**Primary question**

A repository method executes a SQL query and returns rows. How would you unit-test the method, and what would you test against a real database?

**Follow-ups**

1. What exactly should be mocked: the connection, cursor, repository, or database?
2. How do you test parameter binding and ensure values are not interpolated into SQL?
3. How do you test empty results, database exceptions, timeouts, and connection cleanup?
4. How can an integration test remain deterministic?
5. Why can mocking every database interaction produce false confidence?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-test-002)

<a id="q-py-test-003"></a>

## Q-PY-TEST-003 — Patching a boto3 S3 Client

**Difficulty:** Advanced  
**Category:** Python mocking and cloud SDKs  
**Question type:** Practical coding

**Primary question**

Write a unit test that patches the boto3 S3 client used by an application function. Demonstrate how you would assert the expected bucket, key, and upload call without making a real AWS request.

**Follow-ups**

1. Why does patching the name where it is looked up matter?
2. How would you test an SDK exception such as AccessDenied?
3. When would you prefer botocore Stubber or a local S3-compatible integration environment?
4. What behavior is not validated by a mocked client?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-test-003)

<a id="q-py-eng-001"></a>

## Q-PY-ENG-001 — Design a Maintainable Python Ingestion Client

**Difficulty:** Senior  
**Category:** Software design for data engineering  
**Question type:** Design + implementation

**Primary question**

Design a reusable Python client for a paginated external API. It must support authentication, timeouts, retries, rate limiting, structured logging, schema validation, and dependency injection. Explain the boundaries between transport, extraction, transformation, and persistence.

**Follow-ups**

1. How do you distinguish retryable from permanent failures?
2. How do you avoid retrying non-idempotent operations blindly?
3. How do you inject the HTTP session, clock, and sleep function for deterministic tests?
4. How do you prevent credentials or sensitive payloads from appearing in logs?
5. How would you evolve the client without breaking existing pipelines?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-eng-001)


<a id="q-py-obs-001"></a>

## Q-PY-OBS-001 — Design Production-Grade Python Logging Across Microservices

**Difficulty:** Senior  
**Category:** Observability and production operations  
**Question type:** Architecture + implementation + failure analysis

**Primary question**

A Python service receives requests from an API gateway, calls two downstream services, publishes work to a message queue, and runs in Kubernetes. Production support needs searchable JSON logs in ELK or Splunk.

Design a logging approach that provides:

- Structured JSON events with consistent fields such as timestamp, severity, service, environment, and version.
- A correlation identifier that follows a request across HTTP calls and asynchronous message processing.
- Centralized masking of credentials, tokens, and sensitive personal data.
- Useful exception context without leaking secrets.
- Container-safe log delivery and retention.
- Tests proving that correlation and masking work correctly.

Explain the architecture and show the key Python implementation pieces. State what belongs in application code, middleware, the logging pipeline, and the platform.

**Progressive follow-ups**

1. A request arrives with an X-Correlation-ID header. Do you trust it? When do you generate a new ID, validate an incoming value, or preserve it?
2. How do you make the ID available to log records without passing it through every function signature? What changes when execution uses asyncio, a thread pool, or separate processes?
3. Is a correlation ID the same thing as an OpenTelemetry trace ID? Explain when you would use each.
4. A developer logs a payload containing an access_token, password, or email. How can you prevent nested fields from leaking? Why is regex-only masking insufficient?
5. A traceback contains a database URL with credentials. Does masking only the JSON fields protect you?
6. The application runs in Kubernetes and writes to a file using a rotating file handler. What operational problems can this create? Where should rotation and retention normally happen?
7. Logs appear in Splunk but fields are not searchable, timestamps are wrong, and multiline exceptions are split. How do you debug the pipeline?
8. How would you test context isolation between two concurrent requests and prove that one request's correlation ID cannot leak into another?
9. What metrics and alerts would you add beyond logs? How would you avoid logging every record in a high-volume data pipeline?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-obs-001)


<a id="q-py-dep-001"></a>

## Q-PY-DEP-001 — Diagnose and Prevent Python Dependency Conflicts

**Difficulty:** Senior  
**Category:** Packaging, dependency resolution, and reproducible deployments  
**Question type:** Production troubleshooting + implementation

**Primary question**

A production Python ingestion job fails after a deployment with an import or runtime error involving Pydantic. The application directly depends on one Pydantic version, while a newly upgraded library requires an incompatible version. The issue did not appear on the developer's machine.

Explain how you would identify the dependency conflict, resolve it without randomly upgrading or downgrading packages, and prevent the same class of failure from reaching production.

Your answer must cover the dependency graph, version constraints, lockfiles, clean environment reproduction, CI, and the deployed artifact.

**Progressive follow-ups**

1. How do you distinguish a direct dependency conflict from a transitive dependency conflict?
2. What evidence do you collect before changing versions? How do you inspect which package requires the incompatible version?
3. What is the difference between a version range in project metadata and a resolved lockfile?
4. How do Poetry and uv help with resolution and reproducibility? What role does Hatch play, and why should you not assume Hatch itself provides a Poetry-equivalent lockfile workflow?
5. What does `pip check` detect, and what kinds of runtime/API incompatibility can it miss?
6. Why is testing only in an already-populated developer virtual environment weak evidence?
7. How would you ensure the Docker image or deployment artifact contains exactly the dependency set validated by CI?
8. What would you do if two required libraries genuinely cannot coexist in one environment?
9. How would you roll back safely if the conflict is discovered after deployment?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-dep-001)

<a id="q-py-conc-001"></a>

## Q-PY-CONC-001 — Choose the Right Python Concurrency Model for an Ingestion Pipeline

**Difficulty:** Senior  
**Category:** Concurrency, runtime behavior, and resource management  
**Question type:** Architecture + code reasoning

**Primary question**

A Python ingestion job must call several external APIs, parse and normalize the responses, perform a CPU-heavy transformation, and write the results to object storage. Explain how you would choose between sequential execution, `ThreadPoolExecutor`, `ProcessPoolExecutor`, and `asyncio`.

Discuss the GIL, blocking I/O, CPU-bound Python code, bounded concurrency, serialization overhead, API rate limits, and failure handling. Do not assume that using more workers always makes the pipeline faster.

**Progressive follow-ups**

1. What does the GIL prevent, and what does it not prevent?
2. Why can threads improve throughput for blocking network I/O even when Python has a GIL?
3. When is a process pool justified, and what data-transfer costs does it introduce?
4. Why might NumPy or Pandas operations behave differently from pure-Python CPU loops?
5. When is asyncio preferable to threads? What happens if a blocking library call runs directly on the event loop?
6. How would you combine asynchronous extraction with CPU-bound transformation without creating unbounded queues?
7. How do you enforce per-host rate limits, connection limits, deadlines, and backpressure?
8. What happens when one future fails after other tasks have already written output?
9. How would you benchmark the design and prove that concurrency improves end-to-end throughput rather than only API-call time?
10. Why would launching a process pool for five short API calls often be a poor design?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-conc-001)
