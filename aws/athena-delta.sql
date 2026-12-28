-- Athena Delta external table (Day 4); schema inferred from Delta log
CREATE EXTERNAL TABLE IF NOT EXISTS data_lab.gold_electricity_clean
LOCATION 's3://hao-data-lab-2026/gold/electricity_clean'
TBLPROPERTIES ('table_type' = 'DELTA');

SELECT meter_id, SUM(kwh) AS total_kwh, COUNT(*) AS readings
FROM data_lab.gold_electricity_clean
GROUP BY meter_id ORDER BY total_kwh DESC LIMIT 5;
