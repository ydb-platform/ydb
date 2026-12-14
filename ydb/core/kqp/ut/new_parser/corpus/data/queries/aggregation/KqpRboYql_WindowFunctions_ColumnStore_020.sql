PRAGMA YqlSelect = "force";

SELECT b, c, Sum(e) AS sales,
    Rank() OVER w AS rank_in_group,
    Sum(Sum(e)) OVER w AS running_sales,
    Max(Sum(e)) OVER w AS running_max
FROM `/Root/t1`
GROUP BY b, c
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
)
ORDER BY b, c;
