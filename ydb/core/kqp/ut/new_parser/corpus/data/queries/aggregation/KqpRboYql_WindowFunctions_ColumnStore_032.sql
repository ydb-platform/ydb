PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Rank() OVER (PARTITION BY b ORDER BY Sum(e) DESC) AS rank_in_group
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
