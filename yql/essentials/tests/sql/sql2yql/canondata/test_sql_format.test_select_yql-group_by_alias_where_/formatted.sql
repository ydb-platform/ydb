/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    c
FROM (
    SELECT
        1 AS a
)
WHERE
    c == 2
GROUP BY
    a + 1 AS c
;
