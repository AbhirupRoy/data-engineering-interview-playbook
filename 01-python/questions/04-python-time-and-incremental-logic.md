# Python Time, Time Zones, and Incremental Logic — Interview Questions

<a id="q-py-time-001"></a>

## Q-PY-TIME-001 — Handle Time, Time Zones, and Watermarks Correctly in Incremental Python Pipelines

**Difficulty:** Senior  
**Category:** Python datetime semantics, incremental extraction, and deterministic testing  
**Question type:** Code reasoning + design + test strategy  
**Competencies:** Naive versus aware datetimes, UTC discipline, daylight saving time, watermark representation, clock injection

**Scenario**

An incremental job reads rows with `updated_at > :last_watermark` from a source system and loads them into Snowflake. The watermark is stored as a plain string. The job runs in containers (UTC) and on developers' laptops (India Standard Time). The source returns timestamps without a zone. The Snowflake target mixes `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ` columns. After a daylight saving change one day's rows appear missing, and a unit test that uses `datetime.now()` fails around midnight.

**Primary question**

Explain what is going wrong and design the time handling: representation, conversion at boundaries, watermark format, extraction window, and tests. State which problems are Python problems and which are data-contract problems.

**Progressive follow-ups**

1. What is the difference between a naive and an aware `datetime`? What happens when you compare, subtract, or order them? Why is `datetime.utcnow()` a trap?
2. What is the difference between an instant and a local wall-clock time? Give an example where the same wall-clock time maps to two instants, and one where it maps to none.
3. The source supplies naive timestamps. What must you establish before converting them, and how do you handle ambiguous or nonexistent local times?
4. Describe `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, and `TIMESTAMP_TZ` in Snowflake. How does the session time zone affect each? What goes wrong when they are mixed in one pipeline?
5. In which representation do you store the watermark, and why? What does your extraction window look like (bounds, inclusivity, overlap, safety lag)?
6. "Yesterday's data": in which time zone is yesterday defined? How can the business date differ from the UTC date for the same instant?
7. How do you make time-dependent logic deterministic in tests? Compare an injected clock with a library that patches the system clock.
8. Which time cases belong in a test suite (DST transitions, midnight, leap day, equal timestamps)?

**Challenge prompts**

- Two rows have identical `updated_at`. One is read before the watermark advances, the other after. What can be lost, and what design prevents it?
- A developer "fixes" the test by freezing time globally. What could that hide?
- The source team says "we always send local time." Is that a sufficient contract?

**Related existing questions:** [Q-ING-API-002](../../06-data-ingestion/questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-api-002) covers watermark and cursor safety for API extraction; this question covers the time representation and testing beneath it.

**Answer:** [Read the detailed answer](../answers/04-python-time-and-incremental-logic-answers.md#q-py-time-001)
