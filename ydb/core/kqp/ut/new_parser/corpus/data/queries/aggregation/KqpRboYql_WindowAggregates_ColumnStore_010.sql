PRAGMA YqlSelect = "force";

SELECT a, b, c,
    Sum(a) OVER w AS total,
    Max(a) OVER w AS max_a
FROM `/Root/t1`
WINDOW w AS (PARTITION BY b ORDER BY c)
ORDER BY a;
