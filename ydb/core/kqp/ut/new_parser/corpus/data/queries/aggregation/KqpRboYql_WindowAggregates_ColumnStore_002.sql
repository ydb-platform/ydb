PRAGMA YqlSelect = "force";

SELECT a, b,
    Sum(a) OVER w AS total,
    Max(a) OVER w AS max_a
FROM `/Root/t1`
WINDOW w AS (PARTITION BY b ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
ORDER BY a;
