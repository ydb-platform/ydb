PRAGMA YqlSelect = 'force';

SELECT t1.S AS result
FROM (
    SELECT D, S, V
    FROM `/Root/test`
) AS t1
WHERE t1.D = 'd'
ORDER BY result;
