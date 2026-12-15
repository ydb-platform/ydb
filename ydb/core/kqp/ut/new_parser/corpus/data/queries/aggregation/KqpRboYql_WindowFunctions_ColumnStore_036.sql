PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Count(e) OVER w AS earlier_count,
    Avg(e) OVER w AS earlier_avg
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN UNBOUNDED PRECEDING AND 10 PRECEDING
)
ORDER BY a;
