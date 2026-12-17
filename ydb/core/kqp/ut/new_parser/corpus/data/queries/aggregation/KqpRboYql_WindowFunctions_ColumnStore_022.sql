PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS sliding_sum,
    Max(e) OVER w AS sliding_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
)
ORDER BY a;
