PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS ahead_sum,
    Min(e) OVER w AS ahead_min
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING
)
ORDER BY a;
