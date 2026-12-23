PRAGMA YqlSelect = "force";

SELECT a, b, g,
    Rank() OVER w AS rank_in_group,
    DenseRank() OVER w AS dense_rank_in_group
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY g
)
ORDER BY a;
