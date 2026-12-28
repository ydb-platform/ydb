PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS ahead_sum,
    Rank() OVER w AS rank_in_group
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN UNBOUNDED PRECEDING AND 10 FOLLOWING
)
ORDER BY a;
