# Advanced Python — Duck Typing and Interface Design: Detailed Answers

<a id="q-py-adv-004"></a>

## Q-PY-ADV-004 — Use Duck Typing Without Creating Fragile Data Pipelines

[Back to question](../questions/02-python-duck-typing.md#q-py-adv-004)

### 1. Structural behavior

Duck typing means code relies on the operations an object supports rather than requiring it to inherit from a particular concrete class. A framework can accept any adapter that supplies the required behavior.

This can reduce coupling, but an undocumented contract moves errors from construction time to runtime. A missing method or unexpected return type may fail only after a job starts.

### 2. Make the contract explicit

Use a Protocol to describe the expected interface for static checking:

~~~python
from typing import Protocol

class SourceAdapter(Protocol):
    def fetch(self, checkpoint: str | None) -> list[dict]:
        ...

    def validate(self, records: list[dict]) -> None:
        ...

    def close(self) -> None:
        ...
~~~

This is a structural typing contract. Static type checkers can verify compatible implementations without requiring inheritance. Runtime enforcement is separate; a Protocol does not automatically guarantee that an arbitrary object is safe at runtime.

### 3. Abstract base classes versus Protocol

An abstract base class is useful when implementations should share behavior, lifecycle hooks, or runtime-enforced abstract methods. A Protocol is useful when unrelated implementations should satisfy a structural interface without sharing a base class. Neither choice removes the need for validation and tests.

### 4. Contract testing

Run the same contract test suite against every adapter:
- Fetch returns the documented shape.
- Checkpoint handling is deterministic.
- Validation rejects malformed records with documented exceptions.
- Close is safe and releases resources.
- Timeouts and transient failures are mapped consistently.
- Repeated calls obey the documented lifecycle.

Catch exceptions narrowly. An AttributeError raised inside an adapter's own implementation should not be mistaken for a missing interface method.

### 5. Evaluation

### 6. Follow-up answers

1. **Duck typing versus nominal inheritance:** Duck typing accepts an object because it supports the operations the caller needs. Nominal inheritance requires a declared relationship to a base class. Structural compatibility can exist without a shared parent.
2. **Missing methods or wrong return types:** The failure may occur at the first attempted call or later when the caller consumes an unexpected result. Validate critical runtime boundaries and raise a clear contract error rather than allowing a distant, confusing failure.
3. **Protocol and static checking:** A `typing.Protocol` documents required members and lets a static checker verify compatible implementations without inheritance. It does not, by itself, validate arbitrary objects at runtime.
4. **When to prefer an ABC:** Use an abstract base class when shared implementation, lifecycle behavior, registration, or runtime enforcement of abstract methods is valuable. Do not introduce one solely to make unrelated adapters inherit a common type.
5. **Contract tests:** Parameterize one shared test suite over every adapter. Check required operations, return shapes, validation errors, checkpoint behavior, cleanup, and documented retry/error semantics.
6. **Why broad AttributeError handling is dangerous:** It can hide an AttributeError raised by a bug inside the adapter and misreport it as a missing interface member. Catch narrowly around the specific lookup or validate the contract before invoking business behavior.
7. **Versioning the contract:** Add optional capabilities compatibly, document required versus optional members, expose a contract version or capability negotiation where needed, deprecate before removal, and run contract tests against all supported adapters.

1. **Duck typing versus nominal inheritance:** Duck typing accepts an object because it supports the operations the caller needs. Nominal inheritance requires a declared relationship to a base class. Structural compatibility can exist without a shared parent.
2. **Missing methods or wrong return types:** The failure may occur at the first attempted call or later when the caller consumes an unexpected result. Validate critical runtime boundaries and raise a clear contract error rather than allowing a distant, confusing failure.
3. **Protocol and static checking:** A `typing.Protocol` documents required members and lets a static checker verify compatible implementations without inheritance. It does not, by itself, validate arbitrary objects at runtime.
4. **When to prefer an ABC:** Use an abstract base class when shared implementation, lifecycle behavior, registration, or runtime enforcement of abstract methods is valuable. Do not introduce one solely to make unrelated adapters inherit a common type.
5. **Contract tests:** Parameterize one shared test suite over every adapter. Check required operations, return shapes, validation errors, checkpoint behavior, cleanup, and documented retry/error semantics.
6. **Why broad AttributeError handling is dangerous:** It can hide an AttributeError raised by a bug inside the adapter and misreport it as a missing interface member. Catch narrowly around the specific lookup or validate the contract before invoking business behavior.
7. **Versioning the contract:** Add optional capabilities compatibly, document required versus optional members, expose a contract version or capability negotiation where needed, deprecate before removal, and run contract tests against all supported adapters.



- **Weak:** Defines duck typing only as “no need for classes.”
- **Competent:** Explains behavior-based compatibility and runtime risks.
- **Strong:** Uses Protocols, clear contracts, and adapter contract tests.
- **Exceptional:** Balances structural typing, runtime validation, lifecycle ownership, and backward-compatible contract evolution.
