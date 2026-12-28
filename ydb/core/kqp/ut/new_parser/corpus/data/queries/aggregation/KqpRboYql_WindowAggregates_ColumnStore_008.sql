PRAGMA YqlSelect = "force";

SELECT a, b, c,
    Rank() OVER w AS rank_in_group,
    Sum(e) OVER w AS total,
    Count(e) OVER w AS cnt
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
ORDER BY a;
