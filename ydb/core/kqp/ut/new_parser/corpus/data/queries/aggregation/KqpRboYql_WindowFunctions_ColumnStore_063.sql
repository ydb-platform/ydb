PRAGMA YqlSelect = "force";

SELECT a, b, c,
    Count(*) OVER (PARTITION BY b) AS partition_rows,
    Count(*) OVER (PARTITION BY b ORDER BY c) AS rows_so_far,
    Count(*) OVER (PARTITION BY b ORDER BY c, a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS nearby_rows,
    Count(*) OVER (PARTITION BY b ORDER BY c RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS recent_rows
FROM `/Root/t1`
ORDER BY a;
