PRAGMA YqlSelect = "force";

SELECT a, b, c, d, e,
    Sum(e) OVER w AS centred_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY Abs(c - d), a
    ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
)
ORDER BY a;
