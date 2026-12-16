PRAGMA YqlSelect = "force";

SELECT a, b, c, d, e,
    Sum(e) OVER w AS range_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY Abs(c - d)
)
ORDER BY a;
