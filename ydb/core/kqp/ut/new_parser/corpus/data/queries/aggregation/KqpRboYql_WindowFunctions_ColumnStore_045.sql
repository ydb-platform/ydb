PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Count(e) OVER w AS ahead_count,
    Avg(e) OVER w AS ahead_avg
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING
)
ORDER BY a;
