PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS around_sum,
    Count(e) OVER w AS around_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING
)
ORDER BY a;
