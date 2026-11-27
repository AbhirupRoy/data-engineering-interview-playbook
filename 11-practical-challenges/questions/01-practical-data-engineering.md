# Practical Data Engineering Exercises — Interview Questions

<a id="q-practical-de-001"></a>

## Q-PRACTICAL-DE-001 — Implement and Explain a Customer Transaction Transformation

**Difficulty:** Senior  
**Category:** Python, SQL, and PySpark implementation  
**Question type:** Hands-on coding

**Primary question**

You receive customer and transaction datasets. Implement a transformation that:
- Handles null and malformed values using an explicit policy.
- Removes duplicate transaction events deterministically.
- Calculates total transaction amount per customer.
- Returns the top two customers by transaction amount in each city.
- Produces a stable, typed output suitable for Parquet publication.

Ask the candidate to implement the solution in SQL or PySpark, explain the ordering and tie policy, and provide tests with expected output.

**Progressive follow-ups**

1. What are the schemas, keys, and assumptions? How do you distinguish duplicate events from two legitimate transactions with equal values?
2. How do you handle null customer IDs, missing cities, negative amounts, and invalid timestamps?
3. Which ranking function do you choose when ties occur at rank two?
4. How would you test deterministic results across repeated runs?
5. How would you publish the result safely so a retry does not duplicate output?
6. How does the implementation change when the input grows to billions of rows and one city/customer key is heavily skewed?

**Answer:** [Read the detailed answer](../answers/01-practical-data-engineering-answers.md#q-practical-de-001)

<a id="q-practical-de-002"></a>

## Q-PRACTICAL-DE-002 — Review and Optimize a Suspicious PySpark Pipeline

**Difficulty:** Senior  
**Category:** Spark debugging and code review  
**Question type:** Code review + performance diagnosis

**Primary question**

Review this code:

~~~python
df = spark.read.parquet(input_path)
df = df.repartition(500, "customer_id")
result = df.groupBy("customer_id").sum("transaction_amount")
result.cache()
result.write.mode("overwrite").parquet(output_path)
~~~

Explain which operations trigger execution, whether the repartition and cache are justified, what risks exist with the overwrite, and what evidence you need before changing the code.

**Progressive follow-ups**

1. Which operations are lazy and which action triggers the job?
2. Does repartitioning by the aggregation key eliminate the aggregation shuffle in every plan?
3. How could a skewed customer key affect the job?
4. Is caching useful when the result is consumed only once? What storage level is used for DataFrames by default in the Spark version under discussion?
5. What can go wrong if the output path overlaps the input path?
6. How would you make the write atomic or safely published for downstream readers?
7. Which Spark UI and physical-plan metrics would you inspect?
8. How would you prove the optimized version produces the same result?

**Answer:** [Read the detailed answer](../answers/01-practical-data-engineering-answers.md#q-practical-de-002)
