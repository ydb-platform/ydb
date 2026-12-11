PRAGMA YqlSelect = "force";

SELECT a, b,
    Sum(a) OVER w AS total,
    Min(a) OVER w AS min_a,
    Max(a) OVER w AS max_a,
    Avg(a) OVER w AS avg_a,
    Count(a) OVER w AS cnt
FROM `/Root/t1`
WINDOW w AS (PARTITION BY b)
ORDER BY a;
