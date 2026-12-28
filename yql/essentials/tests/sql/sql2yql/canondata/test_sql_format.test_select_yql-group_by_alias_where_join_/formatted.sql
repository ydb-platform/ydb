-- A single source qualifier can name the grouping alias before WHERE.
SELECT
    c
FROM (
    VALUES
        (1, 9),
        (8, 2)
) AS t (
    a,
    c
)
WHERE
    t.c == 9
GROUP BY
    a + 1 AS c
ORDER BY
    c
;

-- CROSS JOIN: alias before WHERE, input column after WHERE.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
CROSS JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
WHERE
    c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- INNER JOIN: alias before WHERE, input column after WHERE.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
INNER JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- LEFT JOIN: alias before WHERE, input column after WHERE.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
LEFT JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- RIGHT JOIN: alias before WHERE, input column after WHERE.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
RIGHT JOIN (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
ON
    t.a == u.b
WHERE
    c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- FULL JOIN: alias before WHERE, input column after WHERE.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
FULL JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- CROSS JOIN: qualified input column.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
CROSS JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
WHERE
    t.c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- INNER JOIN: qualified input column.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
INNER JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    t.c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- LEFT JOIN: qualified input column.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
LEFT JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    t.c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- RIGHT JOIN: qualified input column.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
RIGHT JOIN (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
ON
    t.a == u.b
WHERE
    t.c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;

-- FULL JOIN: qualified input column.
SELECT
    c,
    COUNT(*) AS n
FROM (
    VALUES
        (1, 9),
        (8, 2),
        (3, 9),
        (9, 2)
) AS t (
    a,
    c
)
FULL JOIN (
    VALUES
        (1),
        (8),
        (4)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    t.c == 9
GROUP BY
    t.a + 1 AS c
ORDER BY
    c
;
