PRAGMA YqlSelect = 'force';

SELECT
    c,
    d,
    Sum(v) AS total
FROM (
    SELECT
        1 AS a,
        2 AS b,
        3 AS v
)
GROUP BY
    GROUPING SETS (
        (a + 1 AS c),
        (b + 2 AS d),
        ()
    )
;

SELECT
    c,
    d,
    GROUPING(c, d) AS mask
FROM (
    SELECT
        1 AS a
)
GROUP BY
    GROUPING SETS (
        (a AS c),
        (a AS d)
    )
;

SELECT
    x,
    a,
    GROUPING(x, a) AS mask
FROM (
    SELECT
        1 AS a
)
GROUP BY
    GROUPING SETS (
        (a AS x),
        (a)
    )
;

SELECT
    c == Min(c) AS same_key
FROM (
    SELECT
        1 AS a
)
GROUP BY
    Random(a) AS c
;

SELECT
    c,
    Sum(c) AS total
FROM (
    SELECT
        1 AS a
)
GROUP BY
    ROLLUP (
        a + 1 AS c
    )
;

SELECT
    c
FROM (
    SELECT
        1 AS a,
        9 AS c
)
WHERE
    c == 9
GROUP BY
    a + 1 AS c
;

SELECT
    c
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a + 1 AS c
HAVING
    c == 2
;

SELECT
    c
FROM (
    SELECT
        1 AS a
)
GROUP BY
    CUBE (
        a + 1 AS c
    )
;

SELECT
    c
FROM (
    VALUES
        (1),
        (3)
) AS t (
    a
)
GROUP BY
    a + 1 AS c
ORDER BY
    c DESC
;

SELECT
    Sum(c) AS total
FROM (
    SELECT
        1 AS a,
        2 AS b
)
GROUP BY
    IF(TRUE, a, b) AS c
;

SELECT
    d,
    GROUPING(d) AS mask
FROM (
    SELECT
        1 AS b,
        2 AS a
)
GROUP BY
    GROUPING SETS (
        (IF(TRUE, b, a) AS c),
        (b AS d)
    )
;

SELECT
    x,
    y
FROM (
    SELECT
        1 AS a
)
GROUP BY
    GROUPING SETS (
        (a AS x),
        (a + 1 AS y)
    )
;

SELECT
    c,
    Count(*) OVER (
        PARTITION BY
            c
    ) AS n
FROM (
    SELECT
        1 AS a
)
GROUP BY
    ROLLUP (
        a AS c
    )
;

SELECT
    t.c,
    Min(t.c) AS smallest
FROM (
    VALUES
        (1),
        (2)
) AS t (
    a
)
GROUP BY
    a + 1 AS c
HAVING
    t.c == 2
;

SELECT
    Count(*) OVER (
        ORDER BY
            c
        ROWS UNBOUNDED PRECEDING
    ) AS n
FROM (
    VALUES
        (1),
        (2)
) AS t (
    a
)
GROUP BY
    a + 1 AS c
;

SELECT
    c.x
FROM (
    SELECT
        AsStruct(1 AS x) AS a
)
GROUP BY
    a AS c
HAVING
    c.x == 1
;

SELECT
    *
FROM (
    SELECT
        1 AS a,
        2 AS b
)
GROUP BY
    a,
    b + 1 AS c
;

SELECT
    *
WITHOUT
    c
FROM (
    SELECT
        1 AS a,
        2 AS b
)
GROUP BY
    a,
    b + 1 AS c
;

SELECT
    t.*
FROM (
    VALUES
        (1),
        (2)
) AS t (
    a
)
GROUP BY
    ROLLUP (
        a + 1 AS c
    )
;

SELECT
    *
FROM (
    VALUES
        (1)
) AS t (
    a
)
CROSS JOIN (
    VALUES
        (2)
) AS u (
    b
)
GROUP BY
    t.a + u.b AS c
;

SELECT
    c IN (
        SELECT
            2
    ) AS present
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a + 1 AS c
;

SELECT
    Sum(c) OVER () AS total
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a + 1 AS c
;

SELECT
    u.*
FROM (
    SELECT
        1 AS a
) AS t
CROSS JOIN (
    SELECT
        2 AS a
) AS u
GROUP BY
    GROUPING SETS (
        (t.a, u.a, t.a + u.a AS c)
    )
;

SELECT
    -c AS c
FROM (
    VALUES
        (1, 9),
        (2, 8)
) AS t (
    a,
    c
)
GROUP BY
    a + 1 AS c
ORDER BY
    t.c
;

SELECT
    *
FROM (
    SELECT
        1 AS Int32,
        2 AS x
)
GROUP BY
    Int32,
    x AS y
;

SELECT
    CountIf(c > 1) AS n
FROM (
    SELECT
        1 AS a
)
GROUP BY
    a + 1 AS c
;

SELECT
    x,
    Count(DISTINCT (x + b)) AS n
FROM (
    VALUES
        (1, 10),
        (1, 20),
        (1, 10)
) AS t (
    a,
    b
)
GROUP BY
    a + 1 AS x
;

SELECT
    c,
    d
FROM (
    SELECT
        1 AS a,
        2 AS b
)
GROUP BY
    (a AS c, b AS d)
;

PRAGMA YqlSelectAllowUnnamedGroupByExpr;

SELECT
    IF(TRUE, a, b) AS v,
    c
FROM (
    VALUES
        (1, 9),
        (2, 8)
) AS t (
    a,
    b
)
GROUP BY
    IF(TRUE, a, b),
    b AS c
;
