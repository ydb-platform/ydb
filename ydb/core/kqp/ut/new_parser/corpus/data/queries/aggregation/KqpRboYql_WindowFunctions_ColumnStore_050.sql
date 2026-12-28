PRAGMA YqlSelect = "force";

SELECT a, b, c, e, f,
    RowNumber() OVER w AS row_number_in_group,
    Count(e) OVER w AS suffix_count,
    Min(e) OVER w AS suffix_min,
    Avg(f) OVER w AS suffix_avg
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
)
ORDER BY a;
