# Dimensional Modeling — Detailed Answers

<a id="q-sql-model-001"></a>

## Q-SQL-MODEL-001 — Design Fact and Dimension Tables for an Analytical Business Process

[Back to question](../questions/03-dimensional-modeling.md#q-sql-model-001)

### 1. Declare grain first

A fact table's grain states exactly what one row represents. For example:
- FactOrderLine: one row per order line.
- FactPayment: one row per payment transaction or payment event.
- FactDailyInventory: one row per product, location, and business date.

Do not combine order-line and payment events in one table without a clear common grain. Joining multiple lines to multiple payments can multiply rows and inflate sums.

### 2. Example schema

~~~sql
CREATE TABLE DimCustomer (
  customer_key BIGINT PRIMARY KEY,
  customer_id VARCHAR(50),
  customer_name VARCHAR(200),
  segment VARCHAR(50),
  city VARCHAR(100),
  valid_from TIMESTAMP,
  valid_to TIMESTAMP,
  is_current BOOLEAN
);

CREATE TABLE DimProduct (
  product_key BIGINT PRIMARY KEY,
  product_id VARCHAR(50),
  product_name VARCHAR(200),
  category VARCHAR(100),
  valid_from TIMESTAMP,
  valid_to TIMESTAMP,
  is_current BOOLEAN
);

CREATE TABLE FactOrderLine (
  order_id VARCHAR(50),
  order_line_id VARCHAR(50),
  order_date_key INT,
  customer_key BIGINT,
  product_key BIGINT,
  quantity DECIMAL(18,3),
  gross_amount DECIMAL(18,2),
  discount_amount DECIMAL(18,2),
  net_amount DECIMAL(18,2)
);
~~~

The fact grain is one row per order line. Customer and product surrogate keys point to the dimension versions valid for that fact's business time. A separate payment fact avoids multiplying order-line measures by payment splits.

### 3. Measure behavior

Quantity and monetary amounts are generally additive across order lines and many dimensions, subject to currency conversion and business definitions. Account balances and inventory snapshots are often semi-additive across time: summing daily balances is usually meaningless. Ratios, percentages, and unit prices are non-additive; recompute them from additive numerator/denominator measures.

### 4. Surrogate keys and SCD

A surrogate key identifies a dimension row version. The business key identifies the real-world entity across versions. For Type 2, expire the current row and insert a new version with validity intervals and a new surrogate key. Facts should resolve to the dimension version appropriate to the fact's effective time.

Type 1 overwrites an attribute when history is not required. Type 2 preserves history. The business must specify which attributes require which behavior.

### 5. Late-arriving dimensions and many-to-many relationships

If a fact arrives before its dimension, use an explicit inferred/unknown member strategy and later repair the relationship when the dimension arrives. Preserve source keys and a reconciliation path.

For many-to-many promotions, use a bridge table at a declared grain, potentially with allocation weights. Define how measures are allocated so joining the bridge does not multiply revenue incorrectly.

### 6. Testing and reconciliation

Test uniqueness of dimension surrogate keys, at most one current row per business key where required, non-overlapping validity intervals, valid fact foreign keys, and expected fact grain uniqueness. Reconcile order counts and monetary totals to source systems using agreed filters, currency rules, and time boundaries.

### 7. Evaluation signals

- **Weak:** Creates one wide table and does not state its grain.
- **Competent:** Separates facts and dimensions and understands surrogate keys.
- **Strong:** Handles multiple fact grains, additive behavior, SCD2, and late dimensions.
- **Exceptional:** Explains bridge-table allocation, temporal key resolution, and how joins can silently multiply measures.

---

## Progressive follow-up answers

The answers below follow the exact numbering in the [dimensional-modeling question](../questions/03-dimensional-modeling.md).

<a id="q-sql-model-001-follow-ups"></a>

### Q-SQL-MODEL-001 — Follow-up answers

1. **Order-line grain:** One row represents one identifiable line on an order (typically order ID plus line ID). Declare grain before selecting columns because it determines which measures and keys are valid, the uniqueness constraint, and how joins/aggregations behave. Never mix header, line, and payment events without a deliberate common grain.
2. **Separate orders, lines, and payments?** Usually model separate fact tables: order header (one row per order), order line (one row per line), and payment (one row per payment event/transaction). A single order can have many lines and many payments; joining both detail sets directly creates line-by-payment fan-out and double counts. Conform dimensions and aggregate facts to a common reporting grain when combining them.
3. **Measure types:** Additive measures can be summed across all relevant dimensions (e.g. line quantity and sales amount, subject to currency/business rules). Semi-additive measures can be summed across some dimensions but not time (e.g. account or inventory balance snapshots). Non-additive measures include ratios, percentages, and unit prices; calculate them from additive components at the requested grain rather than summing precomputed ratios.
4. **Surrogate versus business key:** Use a warehouse surrogate key to identify a dimension row/version, support Type 2 history, insulate the warehouse from source-key changes/collisions, and provide controlled unknown/inferred members. Retain the source business key for lineage and entity matching. A stable business key can still be appropriate for some dimensions when history and integration requirements are simple.
5. **Type 1 and Type 2:** Type 1 overwrites an attribute when history is intentionally not retained. Type 2 expires the prior row and inserts a new surrogate-keyed version with effective start/end and current flag; resolve each fact to the dimension version valid at the fact's business timestamp. Define inclusive/exclusive interval boundaries and prevent overlapping versions.
6. **Fact before dimension:** Use a designated unknown member or an inferred dimension row keyed by the source business key, preserving the unresolved natural key and lineage. When the full dimension arrives, update/replace the inferred row or re-key affected facts transactionally/idempotently. Track unresolved keys and reconcile them; do not silently drop facts.
7. **Many-to-many promotions:** Use a bridge at a declared grain (for example, order line × promotion), with effective dates and optional allocation weights. If a line's revenue is attributed across promotions, define weights that sum to one (or another explicit allocation rule). Queries must use allocated measures or avoid summing the full line amount once per bridge row.
8. **Referential integrity and reconciliation:** Test dimension surrogate-key uniqueness, business-key/version interval validity, at most one current version where required, fact foreign-key resolution (including documented unknown keys), and uniqueness at the declared fact grain. Reconcile source and warehouse counts and measures using identical status, currency, timezone, and date-boundary rules; test joins for row multiplication and compare pre/post-join totals.
