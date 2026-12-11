PRAGMA YqlSelect = "force";

SELECT a, b, c, f,
    Sum(f) OVER w AS range_sum,
    Avg(f) OVER w AS range_avg
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
)
ORDER BY a;
