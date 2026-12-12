PRAGMA YqlSelect = 'force';

(
    SELECT
        *
    FROM (
        VALUES
            (1)
    ) AS t (
        x
    )
)
UNION ALL
(
    SELECT
        *
    FROM (
        VALUES
            (1)
    ) AS t (
        x
    )
);

SELECT
    1,
    2
UNION ALL
SELECT
    3 AS z,
    4,
    5 AS x
;

SELECT
    7 AS z,
    t.*
WITHOUT
    b
FROM
    AS_TABLE([<|a: 1, b: 2|>]) AS t
UNION ALL
SELECT
    5 AS z,
    u.*
WITHOUT
    b
FROM
    AS_TABLE([<|a: 3, b: 4|>]) AS u
;
