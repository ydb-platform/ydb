SELECT
    c
FROM (
    SELECT
        1 AS a,
        9 AS c
)
WHERE
    a == 1
GROUP BY
    a + 1 AS c
;

SELECT
    c
FROM (
    SELECT
        1 AS a,
        9 AS c
)
GROUP BY
    a + 1 AS c
;

SELECT
    c
FROM (
    SELECT
        1 AS a,
        9 AS c
) AS t
WHERE
    t.c == 9
GROUP BY
    a + 1 AS c
;
