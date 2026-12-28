/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    Count(*) AS n
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a AS c
ORDER BY
    c
;
