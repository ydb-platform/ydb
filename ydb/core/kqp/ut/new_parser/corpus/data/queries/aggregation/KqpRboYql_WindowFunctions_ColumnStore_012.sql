PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Rank() OVER w AS rank_in_group,
    Max(e) OVER w AS running_max,
    Sum(e) OVER w AS running_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY a;
