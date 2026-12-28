PRAGMA YqlSelect = "force";

SELECT a, b, c, f,
    Sum(f) OVER w AS running_sum,
    Avg(f) OVER w AS running_avg,
    Min(f) OVER w AS running_min,
    Max(f) OVER w AS running_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY a;
