PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Sum(Sum(e)) OVER (PARTITION BY b) AS total_sales
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
