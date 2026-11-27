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

- **Weak:** Defines duck typing only as “no need for classes.”
- **Competent:** Explains behavior-based compatibility and runtime risks.
- **Strong:** Uses Protocols, clear contracts, and adapter contract tests.
- **Exceptional:** Balances structural typing, runtime validation, lifecycle ownership, and backward-compatible contract evolution.
