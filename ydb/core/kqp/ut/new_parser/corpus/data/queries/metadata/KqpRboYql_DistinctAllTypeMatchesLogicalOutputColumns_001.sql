PRAGMA YqlSelect = 'force';

SELECT d.k
FROM (
    SELECT DISTINCT k, v
    FROM `/Root/dups`
) AS d
ORDER BY d.k;
