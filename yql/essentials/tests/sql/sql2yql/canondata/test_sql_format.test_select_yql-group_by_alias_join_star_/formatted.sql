PRAGMA YqlSelect = 'force';

SELECT
    *
FROM (
    VALUES
        (1, 2)
) AS t (
    a,
    b
)
JOIN (
    VALUES
        (1, 3)
) AS u (
    a,
    d
)
ON
    t.a == u.a
GROUP BY
    t.a,
    u.a,
    t.b + u.d AS c
;

$lhs = (
    SELECT
        *
    FROM (
        VALUES
            (1, 2),
            (2, 4)
    ) AS t (
        a,
        b
    )
);

$rhs = (
    SELECT
        *
    FROM (
        VALUES
            (1, 3),
            (3, 5)
    ) AS t (
        a,
        d
    )
);

SELECT
    *
FROM
    $lhs AS z
FULL JOIN
    $rhs AS u
ON
    z.a == u.a
GROUP BY
    z.a,
    u.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
;

SELECT
    *
FROM
    $lhs AS z
FULL JOIN
    $rhs AS u
ON
    z.a == u.a
GROUP BY
    z.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
;

SELECT
    *
FROM
    $lhs AS z
FULL JOIN
    $rhs AS u
ON
    z.a == u.a
GROUP BY
    u.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
;

SELECT
    *
WITHOUT
    z.a
FROM
    $lhs AS z
FULL JOIN
    $rhs AS u
ON
    z.a == u.a
GROUP BY
    z.a,
    u.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
;

SELECT
    *
FROM
    $lhs AS z
LEFT JOIN
    $rhs AS u
ON
    z.a == u.a
WHERE
    z.b > 0
GROUP BY
    z.a,
    u.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
HAVING
    c > 0
;

SELECT
    *
FROM
    $lhs AS z
RIGHT JOIN
    $rhs AS u
ON
    z.a == u.a
GROUP BY
    z.a,
    u.a,
    COALESCE(z.b, 0) + COALESCE(u.d, 0) AS c
;
