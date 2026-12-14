PRAGMA YqlSelect = "force";

SELECT a, b, d, e,
    Sum(e) OVER w AS total,
    Avg(f) OVER w AS avg_f
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b, d
    ORDER BY c
    RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
ORDER BY a;
