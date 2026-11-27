# Advanced Python — Duck Typing and Interface Design

<a id="q-py-adv-004"></a>

## Q-PY-ADV-004 — Use Duck Typing Without Creating Fragile Data Pipelines

**Difficulty:** Senior  
**Category:** Python object model and API design  
**Question type:** Code reasoning + design

**Primary question**

A framework accepts several source adapters. Each adapter must expose operations such as fetch, validate, and close, but the framework does not want every adapter to inherit from one concrete base class. Explain how Python duck typing can support this design, what risks it introduces, and how you would make the contract discoverable and testable.

**Progressive follow-ups**

1. What does “if it behaves like a duck” mean in Python, and how is it different from nominal inheritance?
2. What happens if an object implements fetch but not close, or returns an unexpected type?
3. How can typing.Protocol and static type checking document a structural contract?
4. When would an abstract base class be preferable?
5. How would you write contract tests that every adapter implementation must pass?
6. Why is catching AttributeError around an entire adapter operation potentially dangerous?
7. How would you version an adapter contract without breaking existing sources?

**Answer:** [Read the detailed answer](../answers/02-python-duck-typing-answers.md#q-py-adv-004)
