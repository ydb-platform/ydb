PRAGMA YqlSelect = "force";

SELECT b, c,
    Sum(e) * 100 / Sum(Sum(e)) OVER (PARTITION BY b) AS revenue_ratio
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
