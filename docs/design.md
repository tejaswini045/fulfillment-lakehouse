# Design

## Data model

The source is normalised (3NF) so that each fact is written once. Gold is a denormalised star
schema so that questions need few joins.

```mermaid
erDiagram
    dim_customer  ||--o{ fact_order_line : customer_sk
    dim_product   ||--o{ fact_order_line : product_sk
    dim_warehouse ||--o{ fact_order_line : warehouse_id
    dim_date      ||--o{ fact_order_line : order_date_key
    dim_customer  ||--o{ fact_shipment : customer_sk
    dim_warehouse ||--o{ fact_shipment : warehouse_id
    dim_carrier   ||--o{ fact_shipment : carrier_code
    dim_date      ||--o{ fact_shipment : order_date_key
```

| Table | One row is | Type |
|---|---|---|
| `fact_order_line` | one line of an order | Transaction fact |
| `fact_shipment` | one shipment, updated as it moves | Accumulating snapshot |
| `dim_customer`, `dim_product` | one version of a customer or product | SCD type 2 |
| `dim_warehouse`, `dim_carrier`, `dim_date` | one warehouse, carrier or day | Type 1 |
| `cube_delivery` | one combination of month, warehouse and carrier, with subtotals | OLAP cube |
| `mart_supplier_risk` | one supplier whose failure would lose sales | From Neo4j |

## Decisions

**Three databases, each for a reason.** Orders need transactions and foreign keys, so PostgreSQL.
A shipment is one document with a growing list of scans, always read whole, so MongoDB. Supplier
risk means following links to an unknown depth, so Neo4j.

**Bronze keeps the raw JSON string.** When the scanner app starts sending weight as text and adds
a new field, the load still works. Silver handles the change and reports the unknown field.

**Watermarks overlap by 30 minutes.** A transaction can commit after the extract has read the
table but carry an earlier `updated_at`. Reading a little of the previous window again catches
it, and `MERGE` on the business key removes the repeats.

**The watermark moves last.** It is committed only after every check passes. If any step fails,
the next run reads the same window again. Combined with idempotent writes at each layer, a failed
run can always just be run again.

**An old batch cannot overwrite new data.** Each silver `MERGE` updates a row only when the incoming
`updated_at` is at least as recent as the stored one.

**Bad records are kept, not dropped.** `quality.issues` holds the rule, the key and the original
payload. A shipment that arrives before its order waits there and is loaded once the order shows
up. If more than 5% of a batch is held back, the run stops: that is a source problem, not a few bad rows.

**SCD type 2 for price and cost.** Margin must use the cost on the day of the order. The surrogate
key is a hash of the business key and `valid_from`, so a re-run creates the same key.

**Facts update incrementally.** Only orders touched by a batch are recalculated. A scan uploaded
two days late still corrects its shipment.

**Late deliveries get one cause.** Each stage has a target: warehouse 36 h, linehaul 60 h, last
mile 24 h. Together they make the five-day promise. The stage furthest past its target is the cause.

**Deletion vectors are off.** They make Delta updates faster, but Synapse serverless SQL cannot read
tables that use them.

**Synapse serverless, not a dedicated pool.** Queries read the gold files in place and are billed
by data scanned. A dedicated pool costs money by the hour and would need a second copy of the data.

**The parquet mode is a convenience.** `TABLE_FORMAT=parquet` runs the same logic without the Delta
jars, for a machine that cannot download them. It has no transactions and is not for production.
CI uses Delta.
