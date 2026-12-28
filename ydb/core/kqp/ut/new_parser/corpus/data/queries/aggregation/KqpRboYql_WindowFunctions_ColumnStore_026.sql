PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    RowNumber() OVER w AS row_number_in_group,
    Rank() OVER w AS rank_in_group,
    Sum(e) OVER w AS centred_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
)
ORDER BY a;
