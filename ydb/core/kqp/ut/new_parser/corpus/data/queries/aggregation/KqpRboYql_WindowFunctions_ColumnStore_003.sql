PRAGMA YqlSelect = "force";

SELECT a, b, f, e,
    Sum(e) OVER w AS range_sum,
    Count(e) OVER w AS range_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY f DESC
)
ORDER BY a;
