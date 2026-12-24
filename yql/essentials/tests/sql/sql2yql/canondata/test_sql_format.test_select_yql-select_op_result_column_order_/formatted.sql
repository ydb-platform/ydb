PRAGMA YqlSelect = 'force';

SELECT
    1 AS z,
    2 AS a
UNION ALL
SELECT
    3 AS z,
    4 AS a
ORDER BY
    z
;

SELECT
    1 AS z,
    2 AS a
UNION ALL
SELECT
    3 AS z,
    4 AS a
FROM
    AS_TABLE([])
ORDER BY
    z
;
