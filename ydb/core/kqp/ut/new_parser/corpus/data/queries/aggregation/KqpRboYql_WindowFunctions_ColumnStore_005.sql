PRAGMA YqlSelect = "force";

SELECT a, e,
    Sum(e) OVER (ORDER BY a ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS sliding_sum
FROM `/Root/t1`
ORDER BY a;
