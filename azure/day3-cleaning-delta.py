# Databricks serverless notebook (Day 3): silver Parquet -> gold Delta
from pyspark.sql import functions as F
from delta.tables import DeltaTable

silver = "abfss://silver@stdatalabhao2026.dfs.core.windows.net/electricity_sample.parquet"
gold = "abfss://gold@stdatalabhao2026.dfs.core.windows.net/electricity_clean"

df = spark.read.parquet(silver).select(
    "meter_id",
    F.to_timestamp("reading_time").alias("reading_time"),
    F.col("kwh").cast("double"),
)
# Filter FIRST, then dedupe (dedup-first loses valid rows sharing a key)
clean = (df.filter(F.col("meter_id").isNotNull() & F.col("reading_time").isNotNull()
                   & (F.col("kwh") >= 0) & (F.col("kwh") <= 100))
           .dropDuplicates(["meter_id", "reading_time"]))
clean.write.format("delta").mode("overwrite").save(gold)

# MERGE upsert demo + time travel
updates = spark.createDataFrame(
    [("M0001", "2026-12-01 00:00:00", 1.23), ("M999999", "2026-12-01 00:00:00", 3.45)],
    ["meter_id", "reading_time", "kwh"]).withColumn(
    "reading_time", F.to_timestamp("reading_time"))
(DeltaTable.forPath(spark, gold).alias("t")
 .merge(updates.alias("s"), "t.meter_id=s.meter_id AND t.reading_time=s.reading_time")
 .whenMatchedUpdate(set={"kwh": "s.kwh"}).whenNotMatchedInsertAll().execute())
print(spark.read.format("delta").option("versionAsOf", 0).load(gold).count())
