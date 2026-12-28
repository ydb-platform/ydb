PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS range_sum,
    Count(e) OVER w AS range_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY a;
