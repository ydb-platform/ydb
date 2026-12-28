PRAGMA YqlSelect = "force";

SELECT b, c, cumulative_sales,
    Max(cumulative_sales) OVER (
        PARTITION BY b
        ORDER BY c
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS peak_cumulative_sales
FROM (
    SELECT b, c,
        Sum(Sum(e)) OVER (
            PARTITION BY b
            ORDER BY c
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_sales
    FROM `/Root/t1`
    GROUP BY b, c
)
ORDER BY b, c;
