PRAGMA YqlSelect = "force";

SELECT a, b, g, e,
    Sum(e) OVER w AS running_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY g, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY a;
