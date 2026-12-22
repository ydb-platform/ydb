PRAGMA YqlSelect = 'force';
SELECT s.b, t2.c
FROM (
    SELECT DISTINCT b
    FROM `/Root/t1`
) AS s
LEFT JOIN `/Root/t2` AS t2 ON s.b = t2.a
WHERE s.b = 2;
