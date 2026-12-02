# Pandas — Detailed Interview Answers

<a id="q-py-data-001"></a>
## Q-PY-DATA-001 — Transform, Aggregate, Reshape, and Validate DataFrames

[Back to question](../questions/01-pandas-interview-questions.md#q-py-data-001)

### Merge safely

```python
import pandas as pd

orders = pd.DataFrame({
    "customer_id": [1, 1, 2],
    "product": ["A", "B", "A"],
    "quantity": [2, 1, 3],
    "unit_price": [10.0, 20.0, 10.0],
})
customers = pd.DataFrame({
    "cust_key": [1, 2],
    "region": ["East", "West"],
})
enriched = orders.merge(
    customers, left_on="customer_id", right_on="cust_key",
    how="left", validate="many_to_one", indicator=True
)
assert (enriched["_merge"] == "both").all()
enriched["revenue"] = enriched["quantity"] * enriched["unit_price"]
summary = (enriched.groupby(["region"], dropna=False)
           .agg(revenue=("revenue", "sum"),
                units=("quantity", "sum"),
                lines=("product", "size"))
           .reset_index())
print(summary)
```

`validate="many_to_one"` catches duplicate dimension keys that could multiply fact rows. The merge indicator exposes unmatched facts. Define whether unmatched rows should be retained, quarantined, or rejected.

### Missing values and transformations

Use `isna()` to profile missingness. Missing identifiers often require rejection/quarantine; missing measures may remain NULL or be imputed only under an explicit business definition; forward fill is valid only for ordered data within the same entity. Do not fill every NULL with zero.

- Series.map maps values in one Series (often using a dict).
- DataFrame.apply applies a function along an axis; row-wise apply often invokes Python per row.
- Prefer vectorized arithmetic, comparisons, string/datetime accessors, and NumPy operations.
- In current Pandas, DataFrame.applymap is deprecated in favor of DataFrame.map for element-wise DataFrame mapping; check the target version.

### Grouping, reshaping, ranking, and rolling

```python
wide = enriched.pivot_table(
    index="region", columns="product", values="revenue",
    aggfunc="sum", fill_value=0
)
```

`pivot()` requires unique index/column pairs; `pivot_table()` aggregates duplicates. Ranking methods (`average`, `min`, `max`, `first`, `dense`) encode different tie policies.

```python
enriched["rank"] = enriched.groupby("product")["revenue"].rank(
    method="dense", ascending=False
)
```

A seven-row rolling window is not necessarily seven calendar days when dates are missing or duplicated. Time-offset windows have different semantics and require datetime ordering/indexing appropriate to the Pandas version.

### Outliers, categories, and scale

The IQR rule (Q1 - 1.5×IQR, Q3 + 1.5×IQR) is a heuristic, not proof that an extreme value is erroneous. Apply it to meaningful cohorts and investigate before deleting records. `get_dummies` creates indicator columns; align category levels between training and inference to avoid inconsistent schemas and leakage.

Pandas is in-memory. Estimate footprint with `memory_usage(deep=True)`, select needed columns, choose efficient dtypes, process chunks where semantics permit, or use Spark when the working set exceeds memory. Chunking requires explicit state for global joins, deduplication, exact quantiles, and cross-chunk aggregates.

### Tests and evaluation

### Follow-up answers

1. **Merge cardinality:** Use `validate="one_to_one"`, `"one_to_many"`, or `"many_to_one"` to assert the intended relationship. Check unmatched rows with `indicator=True`, and compare row counts where the business contract expects preservation. Do not use `many_to_many` as a substitute for understanding duplicates.
2. **Different missing-value policies:** A missing business key usually prevents reliable matching and should be rejected or quarantined. A missing measure may remain NULL or follow a documented imputation rule. A missing category may be represented as an explicit unknown bucket if reporting semantics require it. Zero is not a universal replacement.
3. **Duplicate pivot pairs:** `pivot()` raises because it cannot choose one value for a non-unique index/column pair. Use `pivot_table()` only after selecting an appropriate aggregation function; aggregation changes the meaning of the result.
4. **Ties and missing dates:** Choose a ranking method that matches the tie policy (`min`, `max`, `average`, `first`, or `dense`). Sort explicitly before using order-dependent methods. For rolling calculations, distinguish a fixed number of rows from a time-offset window; define how missing dates and duplicate timestamps are handled.
5. **Row-wise apply:** It commonly invokes Python-level function calls per row and loses much of Pandas' vectorized execution advantage. Prefer vectorized Series/DataFrame operations, built-in groupby operations, or NumPy functions when semantics permit.
6. **Data larger than memory:** Project only needed columns, choose efficient dtypes, and process chunks when the operation is composable across chunks. Global deduplication, exact quantiles, joins, and distinct counts need state or a shuffle; naive independent chunk processing changes their semantics. Move to a distributed engine when the working set or required global operation exceeds a safe single-process design.



Test duplicate dimension keys, unmatched keys, NULL identifiers/measures, duplicate pivot keys, ties, empty frames, and output schema. Compare duplicate-preserving results; converting to a set can hide duplicate-row defects.

Weak: blanket fillna(0), unchecked merges, or row-wise apply for simple vectorizable work. Strong: validates cardinality, preserves NULL meaning, handles ties, and explains memory. Exceptional: proposes chunked/distributed alternatives without changing global correctness and tests adversarial fixtures.
