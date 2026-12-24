/* custom error: must appear in GROUP BY */
PRAGMA YqlSelect = 'force';

SELECT
    a
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a AS c
;
