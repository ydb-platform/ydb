PRAGMA YqlSelect = 'force';
SELECT s.b, s.total, t2.c
FROM (
    SELECT b, SUM(c) AS total
    FROM `/Root/t1`
    GROUP BY b
) AS s
LEFT JOIN `/Root/t2` AS t2 ON s.b = t2.a
WHERE s.b = 2 AND s.total > 500;
