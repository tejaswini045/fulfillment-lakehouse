-- Serving layer: Synapse serverless SQL reads the gold Delta files in place, so there is no
-- second copy of the data and nothing to pay for while nobody is querying.
-- Replace <storage-account> before running.
CREATE DATABASE fulfillment COLLATE Latin1_General_100_BIN2_UTF8;
GO
USE fulfillment;
GO
CREATE MASTER KEY;  -- protects the credential below
CREATE DATABASE SCOPED CREDENTIAL workspace_identity WITH IDENTITY = 'Managed Identity';
CREATE EXTERNAL DATA SOURCE gold WITH (
    LOCATION = 'https://<storage-account>.dfs.core.windows.net/lake/gold',
    CREDENTIAL = workspace_identity
);
GO
CREATE VIEW dbo.dim_customer    AS SELECT * FROM OPENROWSET(BULK 'dim_customer',    DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_product     AS SELECT * FROM OPENROWSET(BULK 'dim_product',     DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_warehouse   AS SELECT * FROM OPENROWSET(BULK 'dim_warehouse',   DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_date        AS SELECT * FROM OPENROWSET(BULK 'dim_date',        DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.fact_order_line AS SELECT * FROM OPENROWSET(BULK 'fact_order_line', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.fact_shipment   AS SELECT * FROM OPENROWSET(BULK 'fact_shipment',   DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.cube_delivery   AS SELECT * FROM OPENROWSET(BULK 'cube_delivery',   DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
-- Example: monthly sales and margin by category, at the prices that applied when each order was placed.
SELECT d.month, p.category, SUM(f.revenue) AS revenue, SUM(f.margin) AS margin
FROM dbo.fact_order_line AS f
JOIN dbo.dim_date AS d ON d.date_key = f.order_date_key
JOIN dbo.dim_product AS p ON p.product_sk = f.product_sk
WHERE f.status <> 'CANCELLED'
GROUP BY d.month, p.category
ORDER BY d.month, p.category;
