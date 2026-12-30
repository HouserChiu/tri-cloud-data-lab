# Live cloud access for the electricity agent (read-only)

Status on 2026-12-30: no AWS/Azure/GCP credentials or CLIs exist on the
machine that built the agent, so it runs on the local replay of the
committed pipeline logic (totals match the verified cloud gold results).
`load_gold()` is already pluggable: set the env vars below and the same
tools query the live gold tables. Only read-only credentials are needed.
Never paste keys into chat, code, or this repo — use each cloud's secure
credential store / local config.

Cost guardrails for all three: gold is ~16.8k rows, so every query scans
well under 1 MB. Keep budgets/alerts on (already set), prefer serverless
query engines, and delete the credentials when the lab ends (see
`../CLEANUP.md`). Free-credit expiry: Azure ~2027-01-27, AWS Free plan
~6 months from 2026-12-28, GCP trial to 2027-03-29.

## AWS — Athena over the Delta gold table on S3

1. IAM → Users → create `electricity-agent-ro` (console access OFF).
2. Attach a scoped policy: `athena:StartQueryExecution`,
   `athena:GetQueryExecution`, `athena:GetQueryResults`,
   `glue:GetTable`/`glue:GetDatabase` on the lab database,
   `s3:GetObject`/`s3:ListBucket` on `hao-data-lab-2026` (gold prefix),
   `s3:PutObject` only on the Athena results prefix. No write access to
   gold. (Lake Formation: grant SELECT on the gold table to this user.)
3. Create an access key for the user; store it with `aws configure`
   locally (never in the repo).
4. `pip install boto3`, then set:
   `ATHENA_DATABASE=<glue db> ATHENA_TABLE=<gold table>`
   `ATHENA_OUTPUT=s3://hao-data-lab-2026/athena-results/ AWS_REGION=<region>`
5. Athena charges $5/TB scanned (10 MB minimum per query) — this table
   costs a fraction of a cent per query; the Free plan credit covers it.
   Do not upgrade to the Paid plan for this.

## GCP — BigQuery native gold table

1. IAM → Service Accounts → create `electricity-agent-ro`.
2. Grant only `roles/bigquery.dataViewer` on the lab dataset and
   `roles/bigquery.jobUser` on the project. Nothing else.
3. Create a JSON key; store it outside the repo and point
   `GOOGLE_APPLICATION_CREDENTIALS` at it (or use `gcloud auth
   application-default login` on your own machine instead of a key).
4. `pip install google-cloud-bigquery`, then set
   `BIGQUERY_TABLE=<project>.<dataset>.<gold table>`.
5. BigQuery on-demand is $6.25/TB scanned with 1 TB/month free — this
   table is far below the free tier.

## Azure — Synapse serverless over Delta on ADLS

1. Synapse workspace → create a SQL login/user for the agent, or use a
   Microsoft Entra app registration with a client secret stored in Key
   Vault. Grant `Storage Blob Data Reader` on `stdatalabhao2026`
   (gold container) to the workspace managed identity / app only.
2. In the serverless SQL pool, create a view over the gold Delta folder,
   e.g. `dbo.gold_electricity` via `OPENROWSET(... FORMAT='DELTA')`
   (deletion vectors already disabled in this lab — see README lesson 1),
   and `GRANT SELECT` on that view to the agent login. No other grants.
3. `pip install pyodbc` (+ Microsoft ODBC Driver 18), then set
   `SYNAPSE_CONNECTION_STRING=<ODBC string with the read-only login>`
   `SYNAPSE_GOLD_VIEW=dbo.gold_electricity`.
4. Synapse serverless is $5/TB processed, no idle cost — cents at this
   scale, inside the free credit window.

## Verify after plugging in

```bash
python3 agent/electricity_agent.py --tools-only "compare the three clouds"
```

Expected live numbers (post-MERGE): AWS/GCP 16,801 rows / 23,673.916 kWh,
Azure 16,800 / 23,672.621 kWh. If a cloud returns different numbers, the
live table changed — investigate before trusting either side.
