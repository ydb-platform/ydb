PRAGMA YqlSelect = "force";

SELECT b, d, Sum(e) AS sales,
    Avg(Sum(e)) OVER (PARTITION BY b, d) AS avg_sales
FROM `/Root/t1`
GROUP BY b, d, c
ORDER BY b, d, sales;
