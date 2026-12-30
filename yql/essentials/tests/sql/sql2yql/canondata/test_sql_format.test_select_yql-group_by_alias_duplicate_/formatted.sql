/* custom error: :11:9: Error: Duplicate GROUP BY alias: c */
PRAGMA YqlSelect = 'force';

SELECT
    Count(*)
FROM (
    SELECT
        1 AS a
)
GROUP BY
    GROUPING SETS (
        (a AS c),
        (
            a + 1 AS c
        )
    )
;
