import sqlite3
import pandas as pd

conn = sqlite3.connect("ibd_system.db")

q1 = """
WITH recent AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY index_code ORDER BY Date DESC) AS rn
    FROM market_index_daily
)
SELECT index_code,
       MIN(Date) AS start_date,
       MAX(Date) AS end_date,
       SUM(IsAccumulation) AS acc_25d,
       SUM(IsDistribution) AS dist_25d,
       SUM(IsStalling)     AS stall_25d
FROM recent
WHERE rn <= 25
GROUP BY index_code;
"""

q2 = """
SELECT index_code, Date, PctChange, Volume, PrevVolume, IsAccumulation, IsDistribution
FROM market_index_daily
ORDER BY Date DESC, index_code
LIMIT 20;
"""

print("=== 최근 25거래일 합계 ===")
print(pd.read_sql(q1, conn))
print("\n=== 최근 10일 원본 ===")
print(pd.read_sql(q2, conn))

conn.close()
