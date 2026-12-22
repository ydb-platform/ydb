PRAGMA YqlSelect = "force";

SELECT b, c, d, Sum(e) AS sales,
    Rank() OVER (
        PARTITION BY b
        ORDER BY d ASC, c DESC
    ) AS rank_in_group
FROM `/Root/t1`
GROUP BY b, c, d
ORDER BY b, c, d;
