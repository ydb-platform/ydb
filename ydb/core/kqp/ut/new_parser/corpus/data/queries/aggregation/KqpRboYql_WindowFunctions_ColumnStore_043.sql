PRAGMA YqlSelect = "force";

SELECT a, b, g, e,
    Sum(e) OVER w AS range_sum,
    Count(e) OVER w AS range_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY g
)
ORDER BY a;
