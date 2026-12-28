PRAGMA YqlSelect = "force";

SELECT a, b, d, e, c,
    Sum(c) OVER w AS range_sum,
    Count(c) OVER w AS range_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY d, e
)
ORDER BY a;
