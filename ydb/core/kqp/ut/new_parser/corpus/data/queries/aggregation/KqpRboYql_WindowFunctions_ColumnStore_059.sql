PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Avg(Sum(e)) OVER (PARTITION BY b) AS avg_sales,
    Rank() OVER (PARTITION BY b ORDER BY c) AS rank_in_group
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
