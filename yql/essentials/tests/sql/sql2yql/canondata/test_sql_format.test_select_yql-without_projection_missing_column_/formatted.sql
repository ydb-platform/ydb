/* custom error: Error: Member not found: d */
PRAGMA YqlSelect = 'force';

SELECT
    *
WITHOUT
    d
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;
