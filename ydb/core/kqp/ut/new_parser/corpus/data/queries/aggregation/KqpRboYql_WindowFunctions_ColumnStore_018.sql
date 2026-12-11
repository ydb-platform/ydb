PRAGMA YqlSelect = "force";

SELECT b, c, Rank() OVER (PARTITION BY b ORDER BY c) AS rnk
FROM `/Root/t1`
GROUP BY b, c
ORDER BY b, c;
