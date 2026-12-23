/* custom error: No such column: key */
-- An alias absent from the input is visible only before WHERE.
SELECT
    key,
    COUNT(*) AS n
FROM (
    VALUES
        (1),
        (8)
) AS t (
    a
)
INNER JOIN (
    VALUES
        (1),
        (8)
) AS u (
    b
)
ON
    t.a == u.b
WHERE
    key == 9
GROUP BY
    t.a + 1 AS key
;
