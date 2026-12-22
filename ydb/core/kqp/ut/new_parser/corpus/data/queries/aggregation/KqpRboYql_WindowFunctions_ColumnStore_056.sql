PRAGMA YqlSelect = "force";

SELECT a, b, c, d,
    Rank() OVER w AS rank_in_group,
    RowNumber() OVER w AS row_number_in_group
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY Abs(c - d), a
)
ORDER BY a;
