PRAGMA YqlSelect = "force";

SELECT a, b, g, e,
    Sum(e) OVER w AS range_sum,
    Min(e) OVER w AS range_min
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY g DESC
)
ORDER BY a;
