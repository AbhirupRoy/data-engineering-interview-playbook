# Snowflake Data Protection and Recovery — Interview Questions

<a id="q-sf-rec-001"></a>

## Q-SF-REC-001 — Recover Data and Objects with Time Travel, Fail-safe, and Zero-Copy Cloning

**Difficulty:** Senior  
**Category:** Data protection, recovery, storage lifecycle, and operational governance  
**Question type:** Incident scenario + SQL + design trade-offs

**Primary question**

A production Snowflake table was accidentally modified by a faulty MERGE, and a separate incident involved a table being dropped by an operator. The team also wants a safe way to create point-in-time development copies without duplicating an entire production dataset.

Explain how you would use Time Travel, UNDROP, and zero-copy cloning to investigate and recover from these incidents. Distinguish these capabilities from Fail-safe and from a true disaster-recovery strategy. Include retention configuration, cost, access control, validation, and operational safeguards.

**Progressive follow-ups**

1. What does Time Travel preserve, and how do AT and BEFORE differ when querying or cloning a historical state?
2. How would you identify the exact destructive statement and recover the table state immediately before it ran?
3. How would you recover a dropped table? What if a new table with the same name has already been created?
4. What are the default and maximum Time Travel retention periods? How do edition, permanent/transient/temporary table type, and inherited parameters affect the answer?
5. What exactly is Fail-safe? Can a data engineer query it, clone from it, or use it as a normal seven-day backup?
6. Why is a zero-copy clone initially storage-efficient? Under what conditions does its storage consumption increase?
7. What happens to grants, tasks, streams, stages, pipes, and other dependent objects when a database or schema is cloned?
8. How would you safely recover only a subset of rows without overwriting valid changes made after the incident?
9. How would you test recovery procedures, monitor retention, estimate storage cost, and prevent a repeat incident?
10. When are Time Travel and cloning insufficient, and what additional capabilities are needed for cross-region/account disaster recovery?

**Answer:** [Read the detailed answer](../answers/03-snowflake-data-protection-and-recovery-answers.md#q-sf-rec-001)
