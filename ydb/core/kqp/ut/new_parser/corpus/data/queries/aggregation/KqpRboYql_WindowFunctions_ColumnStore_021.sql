PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Count(e) OVER w AS later_count,
    Min(e) OVER w AS later_min
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN 5 FOLLOWING AND 15 FOLLOWING
)
ORDER BY a;
