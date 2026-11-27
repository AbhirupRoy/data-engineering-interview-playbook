# Advanced Python and Testing — Detailed Answers

## Q-PY-ADV-001 — Mutable Default Arguments

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-adv-001)

### What is happening?

Python evaluates a function's default argument expressions once, when the `def` statement executes. The resulting list object is stored in the function's defaults and reused on calls that omit that argument.

```python
def add_record(record, records=[]):
    records.append(record)
    return records

print(add_record("A"))  # ["A"]
print(add_record("B"))  # ["A", "B"]
```

The second call does not receive a new list. It receives the same object that the first call mutated.

This is not a special list bug. It is a consequence of object identity and the lifetime of the default object. The same issue applies to dictionaries, sets, and other mutable defaults.

### Correct implementation

Use `None` as a sentinel and allocate a new list for each call:

```python
def add_record(record, records=None):
    if records is None:
        records = []
    records.append(record)
    return records
```

If callers intentionally want to accumulate into a shared collection, they should pass that collection explicitly.

### Why the `__init__` comparison matters

This is safe with respect to per-instance state:

```python
class Collector:
    def __init__(self):
        self.records = []
```

Each constructor call executes `[]` and assigns a newly created list to that instance. By contrast, a mutable class attribute is shared:

```python
class Collector:
    records = []
```

All instances resolve `records` through the same class-level list unless an instance attribute shadows it.

### Testing the defect

```python
def test_add_record_does_not_leak_between_calls():
    first = add_record("A")
    second = add_record("B")
    assert first == ["A"]
    assert second == ["B"]
```

The test above fails for the original implementation because both names refer to the same accumulated list. A stronger test can also assert object identity where that is part of the contract.

### Interview evaluation

- **Weak:** Says “Python caches the list” without explaining when or where.
- **Competent:** Identifies definition-time evaluation and proposes `None`.
- **Strong:** Explains object identity, distinguishes instance and class attributes, and writes a regression test.
- **Exceptional:** Discusses when shared mutable state is intentional and how to make ownership explicit.

**Red flag:** Claiming that Python creates a fresh default list on every invocation.

## Q-PY-ADV-002 — Object References, Mutation, and Copying

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-adv-002)

### Core mental model

Python variables hold references to objects; assignment does not automatically clone an object. Passing a dictionary to a function passes an object reference. If the function mutates that object, the caller observes the mutation.

A shallow copy creates a new outer container but preserves references to nested values:

```python
source = {"name": "job", "options": {"tags": ["daily"]}}
copied = source.copy()

copied["name"] = "new-job"
copied["options"]["tags"].append("critical")

assert source["name"] == "job"
assert source["options"]["tags"] == ["daily", "critical"]
```

The outer dictionaries are distinct; the nested dictionary and list are shared.

### Shallow versus deep copy

- A shallow copy duplicates only the outer container.
- A deep copy recursively copies objects where supported, using a memo table to handle repeated references and cycles.
- Deep copying can be expensive and may not be meaningful for sockets, locks, file handles, database connections, generators, or custom objects with external state.

Prefer explicit construction of the data you need, immutable data structures, or clear ownership boundaries over reflexively deep-copying everything.

### API design implications

For ingestion frameworks, accidental mutation of shared configuration can cause cross-job contamination. A safer design validates input into a typed model, treats configuration as immutable after construction, and creates per-run mutable state explicitly.

### Interview evaluation

A strong candidate explains aliasing with a concrete nested-object example and does not confuse reassignment with mutation. They should be able to identify where copying belongs in an API contract.

## Q-PY-ADV-003 — Iterators, Generators, and Memory

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-adv-003)

### Iterator protocol

An iterable can produce an iterator. An iterator implements `__iter__()` and `__next__()`; when exhausted, `__next__()` raises `StopIteration`.

A generator function uses `yield` to produce values lazily. Calling it returns a generator object; execution advances as the consumer requests values.

```python
def read_pages(client):
    token = None
    while True:
        page = client.fetch_page(token=token)
        yield from page.items
        token = page.next_token
        if token is None:
            break
```

This avoids materializing every record in memory. It does not guarantee constant memory if the generator itself buffers pages, the consumer collects results into a list, or the client caches responses.

### Failure and cleanup

Exceptions occur at the point iteration advances. A generator can be closed, and a `try/finally` block can release resources. For files and network responses, use context managers so cleanup is explicit even if the consumer stops early.

```python
from contextlib import contextmanager

@contextmanager
def open_response(client):
    response = client.open_stream()
    try:
        yield response
    finally:
        response.close()
```

A generator is normally single-pass because its execution state advances. If repeatability is required, create a fresh iterator or materialize a bounded result deliberately.

### Interview evaluation

Strong answers connect lazy evaluation to backpressure, bounded memory, resource lifetime, and failure propagation. A candidate should recognize that “generator” alone does not make a pipeline memory-safe.

## Q-PY-TEST-001 — Unit Testing a Multi-API Ingestion Pipeline

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-test-001)

### Decompose the pipeline

Separate the workflow into testable boundaries:

1. API client: authentication, HTTP status handling, pagination, timeouts, and retries.
2. Extraction orchestration: source selection, pagination completion, checkpointing, and partial failure policy.
3. Transformation: deterministic mapping, normalization, validation, deduplication, and schema evolution.
4. Persistence adapter: serialization, object keys, upload behavior, and publication/commit semantics.
5. Job orchestration: run metadata, metrics, restart behavior, and final status.

Inject API clients and storage adapters rather than constructing network clients deep inside transformation code.

### Unit tests

- Feed fixed API payloads into pure transformation functions.
- Assert exact output schema, types, null handling, and deterministic ordering where ordering is contractual.
- Simulate 429, 5xx, timeout, malformed JSON, expired credentials, and permanent 4xx responses.
- Test pagination tokens, empty pages, repeated tokens, and page boundaries.
- Verify retry limits and backoff behavior by injecting a fake sleep/clock rather than waiting in real time.
- Test partial-source failure according to an explicit policy: fail the entire run, quarantine that source, or publish a partial result with a visible status.

### Integration tests

Use controlled endpoints or test services and an isolated bucket/database. Validate serialization, credentials/configuration wiring, actual SDK request shape, object permissions, and end-to-end publication. Integration tests should not depend on production data or uncontrolled external rate limits.

### Restartability and duplicates

Define a stable source record key and a run/checkpoint contract. A retry must not silently append duplicate logical records. Depending on the sink, use deterministic object names, staging plus manifest publication, conditional writes, or transactional table commits. Do not claim exactly-once behavior merely because the job records a checkpoint.

### Evaluation

Strong candidates separate transformation correctness from orchestration behavior and understand that mocks cannot prove network, IAM, serialization, or storage semantics.

## Q-PY-TEST-002 — Testing a Database Fetch Operation

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-test-002)

### Unit test boundary

If the method's responsibility is to build a query, bind parameters, execute it, map rows, and handle errors, unit tests can use a fake or mocked connection/cursor. Assert:

- The intended SQL statement or query identifier.
- Values are passed as bound parameters, not interpolated into SQL.
- Returned rows map correctly, including empty results and NULL values.
- Cursor and connection resources close on success and failure.
- Database exceptions are translated or propagated according to the repository contract.

Do not mock the repository method itself when testing the repository; that bypasses the behavior under test.

### Integration test boundary

Run against a disposable database/schema with controlled fixtures. Verify SQL dialect compatibility, actual column types, constraints, transaction behavior, permissions, and driver behavior. Clean up deterministically.

### Parameterization example

```python
cursor.execute(
    "SELECT customer_id FROM customers WHERE status = %s",
    ("ACTIVE",),
)
```

The placeholder syntax varies by driver. The important principle is parameter binding rather than string concatenation.

### Evaluation

A strong candidate knows mocks test collaboration and branching, while a real database test validates SQL and database semantics. They should discuss fixture isolation, transaction rollback, and deterministic setup.

## Q-PY-TEST-003 — Patching a boto3 S3 Client

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-test-003)

### Example

Suppose the application module contains:

```python
# storage.py
import boto3

def upload_file(path, bucket, key):
    client = boto3.client("s3")
    return client.upload_file(path, bucket, key)
```

Patch the symbol where the code under test looks it up:

```python
from unittest.mock import patch
from storage import upload_file

@patch("storage.boto3.client")
def test_upload_file(mock_client_factory):
    mock_s3 = mock_client_factory.return_value

    result = upload_file("data.csv", "warehouse", "daily/data.csv")

    mock_client_factory.assert_called_once_with("s3")
    mock_s3.upload_file.assert_called_once_with(
        "data.csv", "warehouse", "daily/data.csv"
    )
    assert result == mock_s3.upload_file.return_value
```

Patching `boto3.client` globally may not affect a module that imported or captured the client elsewhere. Patch the lookup location used by the code under test.

### Error behavior

Set `side_effect` to a representative exception and assert the application maps or propagates it correctly. Avoid asserting only that a mock was called; also test meaningful application outcomes.

### Alternatives and limitations

- **botocore Stubber:** validates expected SDK operations and parameters without network access.
- **Moto or similar emulation:** useful for broader local behavior, but not identical to AWS.
- **S3-compatible integration:** validates endpoint configuration and common object operations.
- **Real isolated AWS integration:** needed for AWS-specific IAM, policy, encryption, and service behavior that emulators cannot prove.

A mocked client does not validate IAM, endpoint connectivity, multipart behavior, object visibility, or service-side semantics.

## Q-PY-ENG-001 — Design a Maintainable Python Ingestion Client

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-eng-001)

### Suggested architecture

- **Transport:** owns HTTP session, TLS, timeouts, headers, authentication, and response decoding.
- **API resource client:** knows endpoints, pagination protocol, and source-specific semantics.
- **Extraction orchestration:** handles checkpoints, incremental boundaries, and run-level policies.
- **Transformation/validation:** converts source payloads into the target contract.
- **Sink adapter:** publishes data and reports durable outcomes.
- **Observability:** structured logs, metrics, traces, and redacted error context.

Inject dependencies such as the HTTP session, clock, sleeper, credential provider, and sink. This makes retry and time behavior deterministic in tests.

### Retry policy

Retry transient conditions such as connection resets, selected timeouts, 429 responses, and selected 5xx responses, respecting `Retry-After` where applicable. Use bounded exponential backoff with jitter and an overall deadline. Do not retry validation errors or most permanent 4xx responses. Be especially careful with non-idempotent POST operations: use an idempotency key or reconcile outcome before retrying.

### Operational concerns

- Bound concurrency to avoid exhausting source quotas or local resources.
- Redact credentials, tokens, and sensitive payloads.
- Emit request IDs, source name, page/checkpoint, retry count, and elapsed time.
- Version the output contract and validate schema changes.
- Make partial failure policy explicit and observable.

### Evaluation

Exceptional candidates can explain not only class boundaries but also how the design behaves under rate limiting, ambiguous network failure, process restart, schema drift, and partial publication.
