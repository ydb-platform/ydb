PRAGMA YqlSelect = "force";

SELECT a, b, h, e,
    Sum(e) OVER w AS earlier_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY h
    RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
)
ORDER BY a;
