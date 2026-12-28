PRAGMA YqlSelect = "force";

SELECT x.b AS b, x.rank_in_group AS asc_rank, y.rank_in_group AS desc_rank
FROM (
    SELECT b, c, Rank() OVER (PARTITION BY b ORDER BY c ASC) AS rank_in_group
    FROM `/Root/t1`
) AS x
JOIN (
    SELECT b, c, Rank() OVER (PARTITION BY b ORDER BY c DESC) AS rank_in_group
    FROM `/Root/t1`
) AS y
ON x.b == y.b AND x.rank_in_group == y.rank_in_group
ORDER BY b, asc_rank;
