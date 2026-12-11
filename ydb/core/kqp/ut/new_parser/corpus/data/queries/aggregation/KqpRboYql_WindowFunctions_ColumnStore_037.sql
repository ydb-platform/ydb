PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Max(e) OVER (
        PARTITION BY b
        ORDER BY c, a
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_max
FROM `/Root/t1`
ORDER BY a;
