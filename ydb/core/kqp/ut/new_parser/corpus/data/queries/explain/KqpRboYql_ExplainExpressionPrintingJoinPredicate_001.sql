PRAGMA YqlSelect = 'force';
SELECT count(*)
FROM `/Root/foo` AS t1
INNER JOIN `/Root/bar` AS t2
    ON t1.id = t2.id AND t1.b < t2.c;
