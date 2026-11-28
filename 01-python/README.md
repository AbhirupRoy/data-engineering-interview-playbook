# Advanced Python

**Scope:** Python language behavior and engineering practices used in data platforms, ingestion frameworks, automation, and production data applications.

## Question collections

- [Advanced Python and testing](questions/01-advanced-python-and-testing.md) — mutable defaults, references/copying, iterators/generators, dependency conflicts and lockfiles, concurrency/GIL, API ingestion tests, database tests, boto3 mocking, ingestion-client design, and production logging.
- [Duck typing and interface design](questions/02-python-duck-typing.md) — structural contracts, Protocol, runtime risks, and adapter contract tests.
- [Python framework engineering](questions/03-python-framework-engineering.md) — package layout, dependency management, dependency injection, metadata boundaries, concurrency, retries, observability, testing, CI, and consumer versioning.

## Detailed answer collections

- [Advanced Python and testing — detailed answers](answers/01-advanced-python-and-testing-answers.md)
- [Duck typing and interface design — detailed answers](answers/02-python-duck-typing-answers.md)
- [Python framework engineering — detailed answers](answers/03-python-framework-engineering-answers.md)

## Planned coverage

- Object model, references, mutability, copying, and memory behavior.
- Functions, closures, decorators, generators, iterators, and context managers.
- Exceptions, typing, dataclasses, and validation.
- Threading, multiprocessing, asyncio, the GIL, and I/O-bound versus CPU-bound work.
- API clients, pagination, rate limiting, retries, idempotency, and boto3.
- Structured logging, correlation IDs, sensitive-data handling, configuration, packaging, dependency management, and maintainability.

## Related topics

- [Data ingestion and frameworks](../06-data-ingestion/README.md) for applied Python ingestion scenarios.
- [Interview evaluation framework](../12-evaluation-framework/README.md) for evidence-based assessment.

## Pandas practical coverage

Pandas merge cardinality, missing-data policy, groupby/aggregation, pivoting, ranking, rolling calculations, vectorization, outliers, categorical encoding, and memory limits are covered in the [Pandas questions](questions/01-pandas-interview-questions.md) and [detailed answers](answers/01-pandas-interview-answers.md).
