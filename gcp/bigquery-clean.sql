-- BigQuery cleaning + MERGE + time travel (Day 3)
CREATE OR REPLACE TABLE data_lab.gold_electricity_clean AS
SELECT meter_id, reading_time, kwh FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY meter_id, reading_time ORDER BY kwh) AS rn
  FROM data_lab.bronze_electricity
  WHERE meter_id IS NOT NULL AND reading_time IS NOT NULL
    AND kwh BETWEEN 0 AND 100)
WHERE rn = 1;

MERGE data_lab.gold_electricity_clean t
USING (SELECT 'M0001' AS meter_id, TIMESTAMP '2026-12-01 00:00:00' AS reading_time, 1.23 AS kwh
       UNION ALL
       SELECT 'M999999', TIMESTAMP '2026-12-01 00:00:00', 3.45) s
ON t.meter_id = s.meter_id AND t.reading_time = s.reading_time
WHEN MATCHED THEN UPDATE SET kwh = s.kwh
WHEN NOT MATCHED THEN INSERT ROW;

-- Time travel (7-day default window)
SELECT COUNT(*) FROM data_lab.gold_electricity_clean
FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);
