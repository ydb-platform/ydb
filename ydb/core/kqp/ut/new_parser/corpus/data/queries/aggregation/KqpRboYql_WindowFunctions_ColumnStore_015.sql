PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS centred_sum,
    Max(e) OVER w AS centred_max
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
)
ORDER BY a;
