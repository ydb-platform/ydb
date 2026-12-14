PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS ahead_sum,
    Count(e) OVER w AS ahead_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING
)
ORDER BY a;
