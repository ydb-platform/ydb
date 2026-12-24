PRAGMA YqlSelect = 'force';

$data = [<|k: 1, v: 2, `Int32`: 3|>];

$src = (
    SELECT
        k AS key
    FROM
        AS_TABLE($data)
    ORDER BY
        key,
        Int32
);

SELECT
    *
FROM
    $src
;

PRAGMA YqlSelect = 'auto';
PRAGMA Warning('disable', '4504');

$src = (
    SELECT
        a.k AS v
    FROM
        AS_TABLE($data) AS a
    ORDER BY
        a.v
);

SELECT
    *
FROM
    $src
;

$src = (
    SELECT
        a.k
    FROM
        AS_TABLE($data) AS a
    ORDER BY
        a.k
);

SELECT
    *
FROM
    $src
;

$src = (
    SELECT
        k
    FROM
        AS_TABLE($data)
    ORDER BY
        `Int32`
);

SELECT
    *
FROM
    $src
;
