PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS trailing_sum,
    Max(e) OVER w AS trailing_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
)
ORDER BY a;
