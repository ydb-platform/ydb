PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Avg(Sum(e)) OVER w AS avg_sales,
    Sum(Sum(e)) OVER w AS total_sales
FROM `/Root/t1`
GROUP BY b, c
WINDOW w AS (PARTITION BY b)
ORDER BY b, c;
