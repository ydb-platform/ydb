PRAGMA YqlSelect = "force";

SELECT a, b, c,
    Rank() OVER (ORDER BY c ASC) AS asc_rank,
    Rank() OVER (ORDER BY c DESC) AS desc_rank
FROM `/Root/t1`
ORDER BY a;
