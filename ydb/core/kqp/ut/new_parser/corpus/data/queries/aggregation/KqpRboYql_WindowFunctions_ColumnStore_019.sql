PRAGMA YqlSelect = "force";

SELECT a, b, d, e,
    Rank() OVER w AS rank_in_group,
    DenseRank() OVER w AS dense_rank_in_group,
    Sum(c) OVER w AS range_sum
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY d DESC, e
)
ORDER BY a;
