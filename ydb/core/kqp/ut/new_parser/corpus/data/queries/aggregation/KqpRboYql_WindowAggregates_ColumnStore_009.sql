PRAGMA YqlSelect = "force";

SELECT a, b,
    Sum(a) OVER w AS total,
    Min(a) OVER w AS min_a,
    Avg(a) OVER w AS avg_a
FROM `/Root/t1`
WINDOW w AS (PARTITION BY b ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY a;
