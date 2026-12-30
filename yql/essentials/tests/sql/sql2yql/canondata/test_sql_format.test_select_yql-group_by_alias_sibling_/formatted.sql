/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    d
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a + 1 AS c,
    c + 1 AS d
;
