PRAGMA YqlSelect = "force";

SELECT a, g, e,
    Sum(e) OVER (ORDER BY g) AS range_sum
FROM `/Root/t1`
ORDER BY a;
