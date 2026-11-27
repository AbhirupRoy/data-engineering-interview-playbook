# File Formats and Cross-Engine Interoperability — Interview Questions

<a id="q-lake-format-001"></a>

## Q-LAKE-FORMAT-001 — Diagnose Parquet Interoperability Problems Across Hive and Spark

**Difficulty:** Senior  
**Category:** Columnar formats and engine interoperability  
**Question type:** Troubleshooting + internals

**Primary question**

A Parquet dataset is written by a Hive workload and read by a PySpark job. Some columns appear with unexpected types or values, timestamp results differ, and a few partitions are missing from the Spark result. Another team proposes rewriting all files as CSV.

Explain how you would diagnose the issue at the file, table/catalog, and query-engine levels. Describe Parquet's physical organization and the logical type information readers use. Then propose a durable interoperability test strategy.

**Progressive follow-ups**

1. What information is stored in a Parquet file footer, and how do row groups, column chunks, and pages relate?
2. Explain column pruning, predicate pushdown, and statistics-based file skipping. Which are format capabilities and which depend on the reader and query plan?
3. What is the difference between physical storage types and logical annotations? Why do decimals, timestamps, INT96, and time zones deserve special attention?
4. Is the Hive Metastore the only source of schema information for Parquet? Explain the distinction between file schema, table metadata, and partition metadata.
5. How can schema evolution produce missing, renamed, widened, or incompatible fields?
6. Why might partition discovery differ between engines or read paths?
7. What should be checked before blaming case sensitivity or compression defaults?
8. Why is rewriting everything as CSV unlikely to solve the underlying semantic problem?
9. How would you build golden test files and cross-engine read/write tests?
10. How do ORC and Avro differ from Parquet for analytical scans and schema evolution?

**Answer:** [Read the detailed answer](../answers/02-file-formats-and-interoperability-answers.md#q-lake-format-001)

<a id="q-lake-format-002"></a>

## Q-LAKE-FORMAT-002 — Plan a Large-Scale Ingestion When the Source Is One Huge Gzip CSV

**Difficulty:** Senior  
**Category:** Compression, parallelism, and file layout  
**Question type:** Design + performance diagnosis

**Primary question**

A source system delivers a single 100 GB gzip-compressed CSV file to S3 every day. A PySpark job takes far longer than expected because the input is processed with very limited parallelism. The team suggests increasing the number of Spark executors.

Explain why the file layout and compression format constrain parallelism, how you would safely ingest the data, and what changes you would negotiate with the source producer.

**Progressive follow-ups**

1. Why is ordinary gzip generally not splittable for parallel decompression?
2. Why will increasing executor count alone not create independent input splits from one unsplittable file?
3. What are the risks of decompressing the entire file on the driver or on one worker?
4. Compare upstream splitting, multiple source files, and conversion to a splittable columnar format.
5. How would you validate completeness and avoid publishing a partially converted dataset?
6. How do compression codec, file size, row-group size, and task parallelism interact?
7. What should determine the number and size of output Parquet files?
8. How would you test malformed records, quoted delimiters, embedded newlines, and schema drift?

**Answer:** [Read the detailed answer](../answers/02-file-formats-and-interoperability-answers.md#q-lake-format-002)


<a id="q-lake-format-003"></a>

## Q-LAKE-FORMAT-003 — Parse Large and Irregular XML Data Reliably

**Difficulty:** Senior  
**Category:** Semi-structured file ingestion  
**Question type:** Design + implementation + troubleshooting

**Primary question**

A source system delivers large XML files containing nested elements, optional fields, repeated child elements, namespaces, and occasional malformed records. Design a PySpark ingestion strategy that converts the XML into a typed analytical dataset without losing parent-child relationships or silently dropping data.

**Progressive follow-ups**

1. Why is XML parsing more complex than splitting records by line?
2. How do row tags and nested arrays/structs affect the resulting schema?
3. How would you handle namespaces, attributes, optional elements, and repeated child nodes?
4. How do you distinguish missing elements, empty elements, and explicit null-like values?
5. What happens if one malformed record is encountered? Compare fail-fast, permissive, and quarantine policies.
6. How would you process files that are too large to fit in memory?
7. How would you validate row counts and parent-child relationships after flattening?
8. When would you use Spark's XML data source versus parsing in a dedicated preprocessing stage?

**Answer:** [Read the detailed answer](../answers/02-file-formats-and-interoperability-answers.md#q-lake-format-003)
