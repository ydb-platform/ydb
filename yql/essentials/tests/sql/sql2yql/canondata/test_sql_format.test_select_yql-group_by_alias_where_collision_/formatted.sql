/* custom error: Column c in WHERE also names a GROUP BY alias */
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
