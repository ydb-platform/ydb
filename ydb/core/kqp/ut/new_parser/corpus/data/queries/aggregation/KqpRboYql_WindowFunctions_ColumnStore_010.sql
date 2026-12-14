PRAGMA YqlSelect = "force";

SELECT a, e,
    Sum(e) OVER (ORDER BY a RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS nearby_sum
FROM `/Root/t1`
ORDER BY a;
