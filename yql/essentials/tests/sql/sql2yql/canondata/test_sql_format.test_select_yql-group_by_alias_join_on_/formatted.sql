/* custom error: No such column: c */
PRAGMA YqlSelect = 'force';

SELECT
    c
FROM (
    SELECT
        1 AS a
) AS t
JOIN (
    SELECT
        1 AS b
) AS u
ON
    t.c == u.b
GROUP BY
    t.a AS c
;
