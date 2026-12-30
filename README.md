# Tri-Cloud Data Lab — Electricity Meter Pipeline

One mini electricity-meter pipeline, rebuilt on Azure, AWS and GCP in one week
(2026-12-28, free credits only). Same source data, same medallion layers
(bronze → silver → gold), three different stacks. Built as hands-on lab
practice to bridge a self-built HDFS/Spark/Flink background to managed cloud
data services. This is lab work, not production experience.

## Source data

`electricity_sample.csv`: 100 meters × 7 days hourly readings,
16,804 rows, with planted duplicates, nulls, a negative and an outlier.
Columns: `meter_id`, `reading_time`, `kwh`.

Cleaning rule that matters: **filter invalid rows first, then deduplicate**
on `(meter_id, reading_time)`. Dedup-first with arbitrary keep loses a valid
row when an invalid row shares the key (observed: 16,799 vs correct 16,800).

## Architecture per cloud

| Layer | Azure | AWS | GCP |
|---|---|---|---|
| Bronze storage | ADLS Gen2 `stdatalabhao2026/bronze` | S3 `hao-data-lab-2026/bronze` | GCS `hao-data-lab-2026/bronze` |
| Ingest / ETL | Data Factory copy CSV→Parquet | Glue crawler + ETL job | BigQuery load + EXPORT Parquet |
| Silver | Parquet in ADLS | Parquet in S3 | Parquet in GCS |
| Transform | Databricks (serverless) PySpark | Glue Spark job | BigQuery SQL |
| Gold table | Delta on ADLS | Delta on S3 | BigQuery native table |
| Query | Synapse serverless OPENROWSET | Athena (Delta external table) | BigQuery |
| Streaming | Event Hubs → SDK receive → Delta | Kinesis unavailable on Free plan (skipped) | Pub/Sub → BigQuery subscription |
| Governance | Unity Catalog | Lake Formation + Glue catalog | Dataplex + BigQuery labels |

## Verified results (identical logic, three clouds)

- Clean gold rows: 16,800 (Azure dedup-first variant: 16,799, explained above)
- After MERGE upsert demo (1 update + 1 insert): 16,801 / Azure 16,800
- Monthly total: 23,673.916 kWh (AWS/GCP), 23,672.621 kWh (Azure)
- Top meter: M0084, 396.312 kWh — same on all three
- Streaming demo: 100 events, sum 150.5 kWh (Azure + GCP)

## Lessons learned the hard way

1. **Deletion vectors vs Synapse**: Databricks writes Delta with deletion
   vectors by default; Synapse serverless cannot read them. Fix:
   `delta.enableDeletionVectors=false`, `REORG TABLE ... APPLY (PURGE)`,
   `ALTER TABLE DROP FEATURE deletionVectors`.
2. **Timezone shifts daily aggregates**: Glue/Athena timestamp handling
   shifted day boundaries ~8h; monthly total still matched. Totals matching
   does not prove grouping is right.
3. **Serverless streaming limits**: Databricks serverless/shared compute
   rejects the Event Hubs Structured Streaming source; SDK bounded receive
   + batch Delta write is the fallback. Real streaming needs single-user
   or classic compute.
4. **IAM is the pipeline**: every cloud blocked a write/read until a scoped
   role was granted (managed identity / IAM role / service agent). No
   storage keys anywhere.
5. **Free-plan service gates**: AWS Free plan excludes Kinesis/Firehose
   entirely; Lake Formation is included. Check service eligibility before
   designing around a service.
6. **Schema inference differs**: ADF inferred all-String; Glue and BigQuery
   inferred timestamp/numeric. Explicit schemas beat inference.
7. **Unity Catalog catalog creation** needs a managed location on an
   external location when Default Storage is enabled.

## Cost control

- Budgets/alerts on all three clouds before building anything.
- Hourly-billed resources (Event Hubs, Pub/Sub, Dataplex) created, used and
  deleted in the same session.
- Azure free credit ~30 days, AWS Free plan 6 months (no charge unless
  upgraded), GCP trial 90 days. See `CLEANUP.md`.

## Electricity agent (`agent/electricity_agent.py`)

Tool-calling Q&A agent over the gold layer: Workers AI GLM-4.7-Flash picks
tools, numbers come only from tool results (predefined tools instead of
free-form text-to-SQL — controlled and auditable).

- Tools: `query_electricity(cloud, aggregation)` (total / daily+peak /
  top meter), `compare_clouds()` (cross-cloud reconciliation incl. the
  Azure 1-row / 1.295 kWh dedup-order difference), `explain_pipeline(layer)`.
- Data source, honestly: gold tables live in free-tier lab accounts, so the
  agent rebuilds each cloud's gold locally by replaying the committed
  pipeline logic (per-cloud filter/dedup order + MERGE demo). Rebuilt totals
  match the verified cloud results above exactly. Point `load_gold()` at
  Athena/BigQuery/Synapse to query the live tables with the same tools.
- Run: `CF_ACCOUNT_ID=... CF_API_TOKEN=... python3 agent/electricity_agent.py --demo`
  (Workers AI token; `--tools-only "<question>"` works with no LLM).
- Web demo: `agent/worker.js` deployed as its own Cloudflare Worker
  (chat page + `POST /api/electricity-agent`, Workers AI binding, embedded
  aggregates matching the verified totals, 20 req/min/IP rate limit):
  https://tri-cloud-electricity-agent.8jtsnkvbf9515.workers.dev
- Live tables: `load_gold()` switches to Athena/BigQuery/Synapse when the
  env vars in `docs/live-cloud-access.md` are set (read-only credentials,
  step-by-step setup + cost guardrails there). Verified live against all
  three clouds on 2026-12-30. Default stays local replay.
- Architecture diagram: section ④ in
  [`architecture-diagrams.html`](architecture-diagrams.html).
- Scope: lab data on free tiers, single agent loop (max 3 tool rounds),
  no LangGraph/multi-agent — unnecessary at this scale. Not production.

Interview points: controlled tool calling vs free text-to-SQL; hallucination
control (numbers only from tools, no model arithmetic, never sum across
clouds holding the same data); reconciliation as a first-class tool; the
filter-before-dedup lesson surfaced by the agent itself.
