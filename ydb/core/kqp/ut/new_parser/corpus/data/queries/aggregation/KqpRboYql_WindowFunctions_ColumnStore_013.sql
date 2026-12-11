PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS range_sum,
    Min(e) OVER w AS range_min
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY a;
