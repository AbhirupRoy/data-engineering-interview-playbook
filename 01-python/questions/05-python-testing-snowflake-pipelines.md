# Python Testing for Snowflake Pipelines — Interview Questions

<a id="q-py-test-004"></a>

## Q-PY-TEST-004 — Integration-Test a Snowflake Pipeline Using Ephemeral, Isolated Environments

**Difficulty:** Senior  
**Category:** Integration testing, CI design, test isolation, and cost control  
**Question type:** Design + fixture implementation + failure analysis  
**Competencies:** Real-engine testing, isolation, cleanup guarantees, scenario design, failure injection, CI security

**Scenario**

A Python pipeline loads data into Snowflake and applies `MERGE` statements. CI runs on every pull request, and ten pull requests are often open at once. Unit tests use mocks and pass, yet a recent production defect involved SQL that a mock could never have caught. Past experiments with a shared test schema produced collisions, leftovers from crashed runs, and a growing bill. Pull requests also come from forks.

**Primary question**

Design the integration-test setup against a real Snowflake account: isolation unit, naming, fixtures, cleanup (including after crashed runners), cost controls, credential handling, and the scenarios the suite must cover beyond the happy path.

**Progressive follow-ups**

1. What must run against a real Snowflake engine, and what is acceptable to fake? What does a mocked cursor prove?
2. What is the isolation unit: a schema per run, a database per run, or a clone? How are names generated, and how do you guarantee they are unique and safe to use in DDL?
3. Show the fixture shape. How do you guarantee teardown when a test fails, and how do you scope fixtures (session, module, function) to keep the suite fast?
4. A runner is killed mid-test, so no teardown runs. What accumulates, and how do you clean it up safely without a risk to production objects?
5. How do you keep the cost of the suite predictable?
6. How do credentials work for CI, and what about pull requests from forks?
7. List the scenarios beyond the happy path that a data pipeline suite needs and the exact assertion for each.
8. How do you inject a failure between pipeline stages and verify recovery?
9. What makes data tests flaky, and how do you remove those causes?
10. A suite is skipped because credentials are absent. How is that reported?

**Challenge prompts**

- Two parallel tests both create `TEST_SCHEMA`. What goes wrong, and what is the minimum fix?
- The janitor job drops everything older than a day in the CI database. What could that destroy, and what guard rails do you add?
- A test asserts on a row count after a `MERGE` run by two concurrent threads. Why is it unreliable?

**Related existing questions:** [Q-PY-FWK-001](../questions/03-python-framework-engineering.md#q-py-fwk-001) (framework-level integration test lifecycle), [Q-PY-TEST-002](../questions/01-advanced-python-and-testing.md#q-py-test-002), [Q-PY-TEST-003](../questions/01-advanced-python-and-testing.md#q-py-test-003). This question adds ephemeral-environment mechanics, orphan cleanup, cost, fork security, and the scenario matrix.

**Answer:** [Read the detailed answer](../answers/05-python-testing-snowflake-pipelines-answers.md#q-py-test-004)

<a id="q-py-test-005"></a>

## Q-PY-TEST-005 — What a Coverage Target Does and Does Not Prove

**Difficulty:** Advanced  
**Category:** Test quality, mutation testing, and property-based testing  
**Question type:** Code reasoning + strategy  
**Competencies:** Line versus branch coverage, assertion strength, mutation testing, property-based tests, data-quality checks

**Scenario**

An organization requires 90% line coverage. A team's suite reports 100% line coverage for this function, yet production returned the wrong row when two events for a key had the same version number:

~~~python
def latest_per_key(events):
    best = {}
    for event in events:
        key = event["key"]
        if key not in best or event["seq"] >= best[key]["seq"]:
            best[key] = event
    return list(best.values())
~~~

and the test is:

~~~python
def test_returns_one_event_per_key():
    events = [
        {"key": "A", "seq": 1, "event_id": "e1"},
        {"key": "A", "seq": 2, "event_id": "e2"},
        {"key": "B", "seq": 1, "event_id": "e3"},
    ]
    assert len(latest_per_key(events)) == 2
~~~

**Primary question**

Explain what the coverage number measured, what it did not, and how you would build a test strategy that would have caught this defect. State how you would respond to a coverage mandate constructively.

**Progressive follow-ups**

1. What does line coverage measure? How does branch coverage differ? Which one flags a problem in this function?
2. Change `>=` to `>` in the function. Does the supplied test still pass? What does that tell you about the test?
3. What is mutation testing, how does it work, and what does it cost?
4. What property would you state for this function? Show a property-based test that fails on the buggy version and passes on a correct one.
5. How do you test SQL transformation logic, where line coverage does not apply?
6. Which data-quality checks belong inside the pipeline as runtime assertions rather than tests?
7. How would you spot a generated test suite that asserts the implementation rather than the behavior?
8. A manager insists on 90%. How do you respond without being dismissive?

**Challenge prompts**

- The test only checks `len(...) == 2`. List three different wrong implementations that still pass it.
- Coverage rises from 70% to 92% after adding tests; production bugs do not fall. Why?
- When is a coverage threshold useful?

**Related existing questions:** [Q-PY-TEST-001](../questions/01-advanced-python-and-testing.md#q-py-test-001), [Q-SQL-WIN-002](../../02-sql/questions/01-analytical-sql-and-window-functions.md#q-sql-win-002) (deterministic de-duplication with business rules).

**Answer:** [Read the detailed answer](../answers/05-python-testing-snowflake-pipelines-answers.md#q-py-test-005)
