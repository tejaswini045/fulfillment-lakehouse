# Runbook

## Deploy to Azure

These steps have not yet been run against a live subscription; expect to adjust them the first time.
Databricks clusters cost money while running, so delete the resource group when you finish.

You need the Azure CLI, the Databricks CLI, and a PostgreSQL and a MongoDB that Azure can reach.

1. Create the platform. Leave the job id empty for now; the ADF pipeline is added in step 4.

   ```bash
   az group create --name rg-fulfillment --location centralindia
   az deployment group create --resource-group rg-fulfillment --template-file infra/main.bicep \
     --parameters adminLogin=<you@domain> adminObjectId=<your-entra-object-id> alertEmail=<you@domain>
   ```

   The CLI asks for the two connection strings, so they do not end up in your shell history. Note the outputs.
2. Run `sql/control/control_db.sql` on the control database, then its last two lines with the factory's name.
   Your own IP address needs a firewall rule on the SQL server first.
3. In Databricks, create a Unity Catalog storage credential from `accessConnectorId` and an external location
   for `lakeRoot`. Then deploy the job:

   ```bash
   cd databricks
   databricks bundle deploy --target prod --var lake_root=<lakeRoot>
   databricks bundle summary --target prod --var lake_root=<lakeRoot>   # shows the job id
   ```

   Give the Data Factory identity permission to run the job (Can Manage Run).
4. Run the step 1 deployment again with `databricksJobId=<id>` added.
5. In Data Factory, run `pl_daily_fulfillment` once with `windowEnd` set to `2026-12-01T00:00:00Z`.
   If it succeeds, start the `tr_daily` trigger.
6. Run `sql/synapse/serverless_views.sql` in the Synapse workspace.

## When a run fails

An email alert fires within about five minutes. The watermark has not moved, so no data is lost.

| Where it failed | Look at | Then |
|---|---|---|
| Copy from a source | The activity error in Data Factory | Fix the connection and re-run the pipeline for the same window |
| Silver checks | `quality.results`, then open rows in `quality.issues` | If `quarantine_rate` failed, talk to the owner of the source before raising the limit |
| Gold checks | `quality.results` | A mismatch with silver is a bug in `gold.py`; fix it and re-run |

Re-running a window is always safe.

## Backfill

To repeat one day, re-run the pipeline with that day's `windowEnd`. To rebuild gold after changing its
logic, delete the `gold` folder and run the `gold` and `marts` steps for every batch in order. Dimension
history then restarts from today's silver rows, so keep a copy of `dim_customer` and `dim_product` if it matters.
