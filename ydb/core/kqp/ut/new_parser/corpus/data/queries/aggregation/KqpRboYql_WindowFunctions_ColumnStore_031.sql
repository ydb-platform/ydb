PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Rank() OVER (
        PARTITION BY
            Grouping(b) + Grouping(c),
            CASE WHEN Grouping(c) == 0 THEN b ELSE NULL END
        ORDER BY Sum(e) ASC, c DESC
    ) AS rank_within_parent
FROM `/Root/t1`
GROUP BY ROLLUP(b, c)
ORDER BY b, c, sales;
