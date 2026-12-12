PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS recent_sum,
    Max(e) OVER w AS recent_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN 10 PRECEDING AND CURRENT ROW
)
ORDER BY a;
