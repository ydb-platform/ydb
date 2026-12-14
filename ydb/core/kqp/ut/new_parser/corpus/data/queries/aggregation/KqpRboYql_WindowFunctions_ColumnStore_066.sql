PRAGMA YqlSelect = "force";

SELECT c, Sum(e) AS sales,
    Rank() OVER (ORDER BY Sum(e) ASC) AS global_rank
FROM `/Root/t1`
GROUP BY c
ORDER BY c;
