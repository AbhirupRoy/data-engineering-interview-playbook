# File Formats and Cross-Engine Interoperability — Detailed Answers

<a id="q-lake-format-001"></a>

## Q-LAKE-FORMAT-001 — Diagnose Parquet Interoperability Problems Across Hive and Spark

[Back to question](../questions/02-file-formats-and-interoperability.md#q-lake-format-001)

### 1. Separate the layers

Investigate three independent layers rather than treating “Parquet schema” as one thing:

1. **File layer:** footer metadata, physical types, logical annotations, encodings, compression, row groups, and statistics.
2. **Catalog/table layer:** table schema, partition columns, location, SerDe/input format, and partition registration.
3. **Reader/query layer:** engine version, reader implementation, timestamp and decimal interpretation, schema merging, case-sensitivity configuration, partition discovery, and query plan.

A file can be valid Parquet while a table definition or reader configuration interprets it differently.

### 2. Parquet organization

A Parquet file contains column-oriented data organized into row groups. Each row group contains a column chunk for each column. Column chunks are divided into pages, which hold encoded/compressed values and related metadata. The file footer records the schema and metadata describing row groups and column chunks; readers use it to locate and interpret the data.

Column pruning lets a reader avoid loading columns not required by the query. Predicate pushdown can apply filters closer to the scan. Statistics such as min/max and null counts can help skip pages, row groups, or files where supported. These are not magic guarantees: effectiveness depends on data layout, statistics quality, predicates, reader capabilities, and optimizer decisions.

### 3. Physical types and logical types

A physical type describes the low-level representation. Logical annotations describe how that representation should be interpreted, for example as a date, decimal, UTF-8 string, or timestamp. Compatibility issues often arise when writers and readers disagree about logical annotations or legacy representations.

Inspect:
- Decimal precision and scale, and whether values fit the declared target.
- Timestamp logical type, unit, UTC-adjustment semantics, and legacy INT96 use.
- Time-zone conversion rules in the writer and reader.
- Integer widening and signedness assumptions.
- Field names, nested structures, and schema evolution history.

Do not state that all Hive Parquet files use one decimal or timestamp encoding, or that Spark always reads them incorrectly. Behavior depends on versions and writer/reader options. Build tests for the actual engine versions and configurations in use.

### 4. Catalog schema versus file schema

Parquet embeds schema metadata in the file footer. The Hive Metastore stores table-level metadata such as the declared schema, location, storage format, and partition registration. Partition metadata may also carry values or schema details used by a query engine. A reader may use catalog schema, file schema, or a combination according to its read path and options.

Therefore, inspect both the footer and catalog definition. Confirm that all expected partition locations are registered or discoverable, and that partition column types and directory values match expectations.

### 5. Schema evolution and case handling

Additive nullable columns are often easier to evolve than renames, type narrowing, or nested-structure changes. A rename may appear as a dropped old field and a new null field if field identity is not preserved or mapping features are not enabled. Schema merging can be expensive and can mask inconsistent files if used without a policy.

Do not assume Spark case sensitivity or Hive case normalization explains every issue. Inspect the actual configuration and schema returned by each reader. Likewise, compression codec defaults vary by engine/version/configuration; inspect file metadata rather than assuming one engine writes Snappy and another writes uncompressed data.

### 6. Why CSV is not a repair strategy

CSV discards much of the typed schema and columnar metadata that help analytical readers. It introduces parsing ambiguity around quoting, delimiters, escaping, nulls, dates, decimals, and embedded newlines. Converting to CSV can move the problem rather than fix it. Correct the schema contract and cross-engine interpretation, then retain a typed format appropriate to the workload.

### 7. Interoperability test plan

Maintain a small versioned set of golden files covering:
- Primitive and nested types.
- Decimal precision/scale boundaries.
- Dates and timestamps around daylight-saving/time-zone boundaries where applicable.
- Null, missing fields, and schema additions.
- Partitioned and unpartitioned layouts.
- Multiple writer versions and compression codecs.

For each supported engine/version pair, test write-with-A/read-with-B and the reverse where required. Assert schema, row values, null behavior, timestamp semantics, partition visibility, and aggregate checksums. Include representative production files in a compatibility suite before engine upgrades.

### 8. Evaluation signals

- **Weak:** Says Parquet is columnar and suggests converting to CSV.
- **Competent:** Knows footer/schema metadata and checks catalog and reader settings.
- **Strong:** Explains physical versus logical types, timestamp/decimal pitfalls, partition discovery, and reader-dependent pushdown.
- **Exceptional:** Proposes a versioned cross-engine compatibility matrix with golden fixtures and tests semantic equality, not just successful reads.

### 9. Red flags

- Claiming the Hive Metastore is the only place Parquet schema exists.
- Claiming Hive universally lowercases all Parquet fields.
- Treating compression defaults as universal engine properties.
- Assuming predicate pushdown always skips the same amount of data.
- Treating a successful read as proof that timestamps and decimals are semantically correct.

<a id="q-lake-format-002"></a>

## Q-LAKE-FORMAT-002 — Plan a Large-Scale Ingestion When the Source Is One Huge Gzip CSV

[Back to question](../questions/02-file-formats-and-interoperability.md#q-lake-format-002)

### 1. Why more executors may not help

Ordinary gzip streams are generally not splittable at arbitrary byte offsets for independent parallel decompression. A single compressed file can therefore expose only one effective decompression stream/task to a standard Spark CSV reader. Adding executors does not automatically split that one stream into independent tasks.

Confirm the actual codec and input reader behavior. Do not generalize this to every compression format or specialized indexed/splittable gzip implementation.

### 2. Safer options

Preferred options, in order of source feasibility:

1. Ask the producer to publish multiple independently compressed files with a stable manifest and batch identity.
2. Ask the producer to use a splittable compression format supported by the target readers, or deliver uncompressed chunks when network/storage trade-offs justify it.
3. Land the original object immutably, then use a controlled decompression/conversion stage that writes multiple validated Parquet files.
4. Use a specialized splitting/indexing tool only when its format and operational guarantees are understood.

Do not load the 100 GB object into driver memory. A single-node decompression stage may be a bottleneck and must have sufficient disk, memory, and restartability.

### 3. Publication and correctness

Record source object identity, size, checksum/ETag where meaningful, and batch ID. Convert into an isolated staging prefix. Validate parse errors, row counts, key constraints, and business aggregates. Publish a manifest or commit marker only after validation. Readers must consume only committed output. A failed conversion should leave an identifiable incomplete attempt, not a seemingly complete dataset.

### 4. CSV edge cases

CSV parsing is not safely implemented by splitting lines on commas. Quoted fields can contain delimiters and newlines; escaping and quote rules matter. Define encoding, delimiter, quote, escape, header, null, and malformed-record policies explicitly. Test representative malformed and boundary records.

### 5. Output file sizing

Aim for files large enough to avoid excessive listing and task overhead, but not so large that scan parallelism and recovery suffer. The right target depends on row width, compression, downstream concurrency, object-store throughput, and engine behavior. Avoid one tiny output file per input partition or one giant output file for the whole dataset.

### 6. Evaluation signals

- **Weak:** Adds executors and assumes Spark will parallelize decompression.
- **Competent:** Recognizes gzip split limitations and proposes multiple files.
- **Strong:** Designs immutable staging, validation, manifests, and a producer contract.
- **Exceptional:** Quantifies the bottleneck and chooses a conversion architecture with measured throughput, restartability, and downstream file-layout requirements.


<a id="q-lake-format-003"></a>

## Q-LAKE-FORMAT-003 — Parse Large and Irregular XML Data Reliably

[Back to question](../questions/02-file-formats-and-interoperability.md#q-lake-format-003)

### 1. Preserve document structure

XML is hierarchical. A record may contain nested elements, attributes, namespaces, and repeated children. Define the logical record boundary (the row tag in a Spark XML reader) and decide whether repeated children should remain arrays or be normalized into child tables. Flattening multiple independent arrays can create a Cartesian multiplication and duplicate parent measures.

### 2. Schema and parsing policy

Prefer an explicit schema for stable production ingestion. Schema inference can be useful for exploration but may infer inconsistent types from sparse or heterogeneous samples. Define behavior for absent elements, empty strings, attributes, namespaces, and malformed records. Missing, empty, and invalid values are not automatically equivalent.

Spark XML support and option names depend on the Spark distribution and XML data source package/version. Verify the deployed reader implementation and its options. Do not assume XML support is included identically in every Spark distribution.

### 3. Scale and failure handling

Avoid loading an entire large XML document into driver memory. Use a reader that can split/process the chosen record structure, or preprocess the source into independently parseable records when the source format prevents safe parallelization. Validate whether the source document structure and parser support parallel splitting.

Choose fail-fast for strict contracts where any malformed record invalidates the batch. Choose permissive parsing only with an explicit corrupt-record capture path and quarantine/reconciliation. Never silently discard malformed records.

### 4. Validate the transformation

Track source files, record counts, malformed-record counts, and output counts. Validate parent keys, child cardinalities, required fields, and business totals. When exploding arrays, reconcile parent-level measures before and after normalization to ensure joins do not multiply values.

### 5. Evaluation signals

- **Weak:** Uses a generic XML parser to load the whole file into memory.
- **Competent:** Defines a schema and handles malformed records.
- **Strong:** Preserves nested relationships, namespaces, and missing-value semantics.
- **Exceptional:** Chooses a scalable record boundary, validates parser-specific behavior, and reconciles normalized parent/child outputs.
