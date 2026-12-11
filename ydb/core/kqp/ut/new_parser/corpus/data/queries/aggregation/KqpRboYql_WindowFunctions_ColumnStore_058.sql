PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS suffix_sum,
    Max(e) OVER w AS suffix_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
)
ORDER BY a;
