# AWS Data Lake, Catalog and Query Engineering — Interview Questions

All aws data lake, catalog and query engineering questions are grouped in this file. Detailed interviewer answers and follow-ups are in [AWS Data Lake, Catalog and Query Engineering — Detailed Answers](../answers/data-lake-catalog-answers.md).

---

# AWS Data Lake Catalog and Query Engineering — Interview Questions

<a id="q-aws-lake-001"></a>

## Q-AWS-LAKE-001 — Design a Governed S3 Data Lake for Athena and Redshift Consumers

**Difficulty:** Senior  
**Category:** AWS analytics and data lake engineering  
**Question type:** Architecture + query optimization + access-control reasoning

**Primary question**

A data platform stores raw and curated Parquet datasets in Amazon S3. Analysts query the curated data through Amazon Athena, while a data warehouse team needs selected datasets through Amazon Redshift Spectrum. Multiple teams require different table and column access. Schema changes and new partitions arrive daily, and query cost has become unpredictable.

Design the catalog, table layout, access model, and query strategy. Explain the roles and boundaries of AWS Glue Data Catalog, Athena, Redshift Spectrum, Lake Formation, and S3.

**Progressive follow-ups**

1. What does the Glue Data Catalog store, and what does it not store? How does it relate to the S3 objects?
2. How do crawlers differ from explicit table/schema deployment? When can crawler inference create an unstable contract?
3. Explain partition pruning, projection, and file sizing in Athena. When is partition projection useful, and what operational trade-off does it introduce?
4. How do Parquet column pruning and predicate pushdown reduce scanned data? What can prevent them from being effective?
5. When would you choose Athena CTAS, UNLOAD, or a Spark/Glue transformation instead of repeatedly querying raw files?
6. How does Redshift Spectrum access external schemas and Glue Catalog metadata? What work remains inside Redshift versus the external scan layer?
7. What problem does Lake Formation solve beyond ordinary IAM and S3 bucket policies? How do data permissions interact with the underlying IAM role and S3 access?
8. How would you implement least-privilege table, column, and row access for different analyst groups?
9. What changes when the curated table is Iceberg rather than a plain external Parquet table? Which engines and table features must be validated for compatibility?
10. How would you diagnose a query that scans far more data than expected, returns duplicate rows, or sees stale/missing partitions?
11. How would you deploy catalog/schema changes safely across dev, test, and production without relying on an ad hoc crawler run?

**Answer:** [Read the detailed answer](../answers/data-lake-catalog-answers.md#q-aws-lake-001)


---

<!-- Consolidated from 05-aws-cloud/questions/03-aws-data-lake-catalog-and-query-engineering.md; original section content retained. -->
