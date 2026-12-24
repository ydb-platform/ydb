/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    (
        SELECT
            c
    )
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a AS c
;
