# Agentic Data Engineering — Interview Questions

<a id="q-genai-data-001"></a>

## Q-GENAI-DATA-001 — Design an AI-Assisted Data Ingestion Engineering Workflow

**Difficulty:** Senior  
**Category:** GenAI for data engineering  
**Question type:** Architecture + risk analysis

**Primary question**

Your organization maintains a metadata-driven ingestion framework with many source systems. Teams want an AI assistant that can inspect source schemas, propose mappings, generate ingestion configuration, create transformation code and tests, and explain failures.

Design a workflow that improves engineer productivity without allowing an LLM to silently publish incorrect data or unsafe code.

**Progressive follow-ups**

1. Which steps are suitable for deterministic automation, LLM assistance, and human approval?
2. How would you provide the model with source contracts, framework conventions, and approved examples?
3. How do you validate generated SQL, Python, and metadata before execution?
4. How would you prevent hallucinated columns, invented business rules, and unsupported connector capabilities?
5. What would be the approval boundary for production changes?
6. How would you evaluate correctness, usefulness, latency, and cost?
7. How would you version prompts, models, retrieved context, generated artifacts, and approval records?
8. How would you handle sensitive source schemas, sample data, credentials, and access control?

**Answer:** [Read the detailed answer](../answers/01-agentic-data-engineering-answers.md#q-genai-data-001)

<a id="q-genai-data-002"></a>

## Q-GENAI-DATA-002 — Build a Safe Agent for Spark/EMR Incident Diagnosis

**Difficulty:** Senior  
**Category:** Agentic operations and reliability  
**Question type:** Incident scenario + system design

**Primary question**

A production Spark job fails at 2 AM. The on-call engineer wants an agent that can inspect logs, Spark event data, metrics, recent deployments, and job metadata; identify likely causes such as skew, memory pressure, bad input, or infrastructure failure; and recommend or execute recovery actions.

Design the agent and define what it may and may not do autonomously.

**Progressive follow-ups**

1. Which data sources and tools should the agent be allowed to read?
2. How would you distinguish evidence from a model-generated hypothesis?
3. What actions are safe to automate, and which require approval?
4. How would you prevent retry loops, duplicate writes, and unsafe restarts?
5. How do you handle prompt injection hidden in logs or data records?
6. How would you measure diagnostic precision and operational value?
7. What audit trail is required for recommendations and actions?

**Answer:** [Read the detailed answer](../answers/01-agentic-data-engineering-answers.md#q-genai-data-002)

<a id="q-genai-data-003"></a>

## Q-GENAI-DATA-003 — Evaluate RAG and Agents That Explain a Legacy Data Platform

**Difficulty:** Senior  
**Category:** RAG, retrieval, and engineering knowledge  
**Question type:** Architecture + evaluation

**Primary question**

A data engineering organization wants an assistant that can answer questions about a large legacy codebase: source-to-target mappings, lineage, business rules, failure handling, and operational runbooks. Design a retrieval-augmented assistant and explain how you would prove that its answers are grounded and useful.

**Progressive follow-ups**

1. How would you chunk code, SQL, metadata, and documentation differently?
2. What metadata should be attached to each indexed chunk?
3. When would keyword, vector, and hybrid retrieval be appropriate?
4. How would you preserve relationships between jobs, tables, columns, and source systems?
5. How would you cite exact source files and line ranges?
6. How would you evaluate retrieval recall separately from answer quality?
7. How would you prevent access-control leakage and stale documentation answers?
8. When does an agent add value over a simpler retrieval-and-answer workflow?

**Answer:** [Read the detailed answer](../answers/01-agentic-data-engineering-answers.md#q-genai-data-003)
