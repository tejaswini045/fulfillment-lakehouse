-- Source system: a normalised (3NF) order-management database in PostgreSQL.
-- Every table carries updated_at, which the pipeline uses for incremental extraction.

CREATE TABLE IF NOT EXISTS supplier (
    supplier_id   INT PRIMARY KEY,
    supplier_name TEXT        NOT NULL,
    country       TEXT        NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

-- Which supplier buys components from which other supplier (tier 1, 2, 3 ...).
CREATE TABLE IF NOT EXISTS supplier_link (
    upstream_id   INT REFERENCES supplier (supplier_id),
    downstream_id INT REFERENCES supplier (supplier_id),
    updated_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (upstream_id, downstream_id)
);

CREATE TABLE IF NOT EXISTS product (
    product_id   INT PRIMARY KEY,
    product_name TEXT           NOT NULL,
    category     TEXT           NOT NULL,
    unit_cost    NUMERIC(12, 2) NOT NULL,
    unit_price   NUMERIC(12, 2) NOT NULL,
    updated_at   TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS product_supplier (
    product_id  INT REFERENCES product (product_id),
    supplier_id INT REFERENCES supplier (supplier_id),
    updated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (product_id, supplier_id)
);

CREATE TABLE IF NOT EXISTS warehouse (
    warehouse_id INT PRIMARY KEY,
    city         TEXT        NOT NULL,
    state        TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS customer (
    customer_id   INT PRIMARY KEY,
    customer_name TEXT        NOT NULL,
    segment       TEXT        NOT NULL,
    city          TEXT        NOT NULL,   -- free text in the source, so it arrives messy
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS sales_order (
    order_id     INT PRIMARY KEY,
    customer_id  INT         NOT NULL REFERENCES customer (customer_id),
    warehouse_id INT         NOT NULL REFERENCES warehouse (warehouse_id),
    order_ts     TIMESTAMPTZ NOT NULL,
    promised_ts  TIMESTAMPTZ NOT NULL,
    status       TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS order_line (
    order_id   INT            NOT NULL REFERENCES sales_order (order_id),
    line_no    INT            NOT NULL,
    product_id INT            NOT NULL REFERENCES product (product_id),
    quantity   INT            NOT NULL,   -- no CHECK (> 0): the bug the pipeline has to catch
    unit_price NUMERIC(12, 2) NOT NULL,
    discount   NUMERIC(4, 2)  NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (order_id, line_no)
);

CREATE INDEX IF NOT EXISTS ix_customer_updated    ON customer (updated_at);
CREATE INDEX IF NOT EXISTS ix_sales_order_updated ON sales_order (updated_at);
CREATE INDEX IF NOT EXISTS ix_order_line_updated  ON order_line (updated_at);
