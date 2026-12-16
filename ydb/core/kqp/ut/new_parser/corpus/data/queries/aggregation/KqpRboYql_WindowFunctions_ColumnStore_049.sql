PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Avg(Sum(e)) OVER (PARTITION BY b) AS average_sales
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
