PRAGMA YqlSelect = "force";

SELECT a, b,
    Sum(e) OVER w AS total,
    Min(e) OVER w AS min_e,
    Max(e) OVER w AS max_e,
    Avg(e) OVER w AS avg_e,
    Count(e) OVER w AS cnt
FROM `/Root/t1`
WINDOW w AS (PARTITION BY b)
ORDER BY a;
