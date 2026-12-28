PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS partition_sum,
    Max(e) OVER w AS partition_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
ORDER BY a;
