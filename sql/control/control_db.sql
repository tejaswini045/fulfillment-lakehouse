-- Control database (Azure SQL). Data Factory reads its work list and watermarks from here.
CREATE SCHEMA etl;
GO
CREATE TABLE etl.source_object (
    object_name     SYSNAME      NOT NULL PRIMARY KEY,
    source_system   VARCHAR(20)  NOT NULL CHECK (source_system IN ('postgres', 'mongo')),
    watermark_value DATETIME2(0) NOT NULL DEFAULT '1970-01-02',
    is_active       BIT          NOT NULL DEFAULT 1
);
CREATE TABLE etl.batch_log (
    batch_id     DATE         NOT NULL,
    window_end   DATETIME2(0) NOT NULL,
    adf_run_id   VARCHAR(50)  NOT NULL PRIMARY KEY,
    committed_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);
INSERT INTO etl.source_object (object_name, source_system) VALUES
    ('supplier', 'postgres'), ('supplier_link', 'postgres'), ('product', 'postgres'),
    ('product_supplier', 'postgres'), ('warehouse', 'postgres'), ('customer', 'postgres'),
    ('sales_order', 'postgres'), ('order_line', 'postgres'), ('shipment', 'mongo');
GO
-- Runs only after the Databricks job has passed every check. The watermark never moves
-- backwards, so re-running an old window is safe.
CREATE PROCEDURE etl.usp_commit_batch @batch_id DATE, @window_end DATETIME2(0), @adf_run_id VARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRANSACTION;
    UPDATE etl.source_object SET watermark_value = @window_end
    WHERE is_active = 1 AND watermark_value < @window_end;
    INSERT INTO etl.batch_log (batch_id, window_end, adf_run_id) VALUES (@batch_id, @window_end, @adf_run_id);
    COMMIT;
END;
GO
-- Let Data Factory's managed identity in. Replace the name with your factory's name.
-- CREATE USER [<factory-name>] FROM EXTERNAL PROVIDER;
-- GRANT SELECT, EXECUTE ON SCHEMA::etl TO [<factory-name>];
