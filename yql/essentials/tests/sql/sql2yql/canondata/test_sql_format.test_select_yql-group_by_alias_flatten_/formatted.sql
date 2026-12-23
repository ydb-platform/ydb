/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    c
FROM (
    SELECT
        1 AS a
)
    FLATTEN LIST BY (
        [c] AS v
    )
GROUP BY
    a AS c
;
