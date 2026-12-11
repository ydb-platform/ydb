PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Sum(e) OVER w AS suffix_sum,
    DenseRank() OVER w AS dense_rank_in_group
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c
    RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
)
ORDER BY a;
