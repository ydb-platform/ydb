/* custom error: Unable to use DISTINCT by grouping column: c */
PRAGMA YqlSelect = 'force';

SELECT
    Count(DISTINCT c)
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a AS c
;
