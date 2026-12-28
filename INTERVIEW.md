# Interview talk track — tri-cloud lab (honest version)

## 30-second version (EN)

"My production background is a self-built stack — HDFS, Spark, Flink,
Airflow — running an electricity-data platform. To bridge to managed cloud
services, I rebuilt the same mini meter-data pipeline on Azure, AWS and GCP
on free credits: bronze/silver/gold layers, Delta tables with MERGE upserts
and time travel, serverless SQL on top, a streaming demo, and catalog
governance. It's lab work, not production — but I hit real problems:
deletion vectors breaking Synapse reads, timezone shifts in daily
aggregates, IAM scoping on every hop. The concepts transfer directly from
my stack; the managed-service specifics are what I was closing."

## Key mapping (self-built → managed)

- HDFS → ADLS Gen2 / S3 / GCS (object storage + hierarchical namespace)
- Spark on YARN → Databricks serverless / Glue / BigQuery (no cluster ops)
- Hive metastore → Unity Catalog / Glue Data Catalog / Dataplex
- Kafka → Event Hubs / Kinesis / Pub/Sub (partitioned log vs queue+subscription)
- Airflow → Data Factory / MWAA / Cloud Composer
- Flink → Structured Streaming / Dataflow

## Numbers to quote (verified)

16,804 raw → 16,800 clean; MERGE demo 16,801; monthly 23,673.916 kWh;
top meter M0084 396.312 kWh; streaming 100 events / 150.5 kWh.

## If asked "production experience with Azure/AWS/GCP?"

"No — hands-on lab on free credits, one week, end to end. Production is
HDFS/Spark/Flink/Airflow. What transfers: partitioning, medallion layers,
idempotent upserts, data-quality checks. What's new to me in production
terms: managed IAM models, serverless cost behaviour, service limits."
