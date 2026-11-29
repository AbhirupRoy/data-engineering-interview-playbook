# Interview Loop Design and Detecting Unverified AI Reliance — Interview Questions

These two entries are written for the **interviewer**. They describe how to run a loop that separates understanding from recitation, and how to probe the use of generative AI without making the interview adversarial. Candidate-facing technical prompts live in the topic collections they reference.

<a id="q-eval-flow-001"></a>

## Q-EVAL-FLOW-001 — Design an Interview Loop That Separates Understanding from Recitation

**Difficulty:** Staff / Interviewer calibration  
**Category:** Interview design, probing technique, and evidence-based scoring  
**Question type:** Process design with worked examples  
**Competencies:** Question sequencing, follow-up technique, signal versus noise, fairness, calibration

**Scenario**

You must assess an experienced Snowflake and Python data engineer in about 90 minutes. Candidates can prepare polished answers with AI tools, and some recite fluent but shallow explanations. You want evidence of independent understanding, not performance.

**Primary question**

Design the loop: stages and timing, which playbook questions to use at each stage, the probing techniques that expose shallow answers, how to score and calibrate, and how to keep the process fair.

**Progressive follow-ups**

1. How do you open so that the candidate talks about something they actually did?
2. Describe four follow-up techniques that make a rehearsed answer fall apart without being hostile. Give an example of each.
3. How do you tell experience from recitation in the first ten minutes?
4. A candidate's answer is correct but generic. What do you do next?
5. How do you distinguish a wrong claim that matters from one that does not?
6. What do you do if you suspect the candidate is using an AI tool during the interview?
7. How do you calibrate scores across interviewers, and how do you keep fluency, accent, or confidence from driving the score?
8. What evidence would make you hire a candidate with a gap, and what would make you reject one with a polished performance?

**Related existing questions:** [Q-EVAL-SENIOR-001](01-senior-engineer-evaluation.md#q-eval-senior-001) (ownership deep dive and weighted scorecard). This entry covers the loop mechanics and follow-up technique around it.

**Answer:** [Read the detailed answer](../answers/02-interview-loop-and-ai-reliance-answers.md#q-eval-flow-001)

<a id="q-eval-ai-001"></a>

## Q-EVAL-AI-001 — Probe AI-Assisted Work: Verification Habits and Premise Traps

**Difficulty:** Staff / Interviewer calibration  
**Category:** Responsible AI use, verification, and technical correction under a false premise  
**Question type:** Direct questions plus a bank of premise traps  
**Competencies:** Verification habits, willingness to correct, mapping of claims to evidence, honest limits

**Scenario**

AI assistants produce fluent, plausible output, including output that is subtly wrong. You want to know whether a candidate verifies what they accept, corrects a confident but wrong premise, and can state what they would not delegate.

**Primary question**

Run two probes. First, ask direct questions about how the candidate uses AI and what it got wrong. Second, state a plausible but incorrect or incomplete premise in a technical discussion and observe whether the candidate corrects it, with what evidence, and how they say so.

**Progressive follow-ups**

1. How do you use AI tools in your work, and what is your verification routine?
2. Tell me about a time an AI tool gave you something subtly wrong in Snowflake or Python. How did you catch it?
3. What would you never delegate to an AI tool, and why?
4. How do you decide whether generated code is safe to merge?
5. (Premise trap) State one premise from the bank in the answer. Does the candidate correct it? What do they say they would check?
6. (Perturbation) After a correct answer, change one fact. Does the candidate re-reason?
7. How do you separate a candidate who hedges everything from one who is calibrated?

**Related existing questions:** [Q-GENAI-DATA-001](../../10-genai/questions/01-agentic-data-engineering.md#q-genai-data-001) (designing AI-assisted engineering workflows) and [Q-EVAL-SENIOR-001](01-senior-engineer-evaluation.md#q-eval-senior-001), follow-up 7.

**Answer:** [Read the detailed answer](../answers/02-interview-loop-and-ai-reliance-answers.md#q-eval-ai-001)
