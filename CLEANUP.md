# Cleanup & credit deadlines

## Already deleted (same-session, verified)
- Azure Event Hubs namespace `evh-data-lab-hao`
- GCP Pub/Sub topic `meter-readings` + subscription `meter-readings-bq`
- GCP Dataplex lake/zone/asset

## Keep (near-zero cost, portfolio evidence)
- Azure: rg-data-lab (ADLS, ADF, Databricks workspace, Synapse serverless)
- AWS: S3 bucket, Glue catalog/jobs, Athena table, Lake Formation registration
- GCP: GCS bucket, BigQuery dataset/tables

## Deadlines
- Azure free credit expires ~2027-01-27: no upgrade = services disabled,
  no card charge. Decide before then whether to upgrade or let it lapse.
- GCP trial credit expires 2027-03-29: upgrade required to keep resources
  after trial; watch the HK$195 manual-payment entries (ledger HK$0).
- AWS Free plan ~6 months from 2026-12-28; credits expire 2027-12-28.
  No charge unless upgraded to Paid plan.
