/* custom error: Error: Member not found: a */
PRAGMA YqlSelect = 'force';

SELECT
    x.*
WITHOUT
    x.a
FROM (
    SELECT
        1 AS b
) AS x;
