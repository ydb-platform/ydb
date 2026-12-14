PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Sum(Sum(e)) OVER (
        PARTITION BY b
        ORDER BY c
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_sales
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
