PRAGMA YqlSelect = "force";

SELECT b, c, sales, rank_in_group FROM (
    SELECT b, c, Sum(e) AS sales,
        Rank() OVER (PARTITION BY b ORDER BY Sum(e) DESC) AS rank_in_group
    FROM `/Root/t1`
    GROUP BY b, c
) ORDER BY rank_in_group, sales, b, c LIMIT 100;
