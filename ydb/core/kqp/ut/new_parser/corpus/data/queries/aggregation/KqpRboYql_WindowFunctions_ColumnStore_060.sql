PRAGMA YqlSelect = "force";

SELECT a, b, f,
    Sum(f) OVER w AS partition_sum,
    Avg(f) OVER w AS partition_avg,
    Count(f) OVER w AS partition_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
ORDER BY a;
