PRAGMA YqlSelect = "force";

SELECT a, b, c, d, e,
    Sum(e) OVER w AS nearby_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY Abs(c - d)
    RANGE BETWEEN 50 PRECEDING AND CURRENT ROW
)
ORDER BY a;
