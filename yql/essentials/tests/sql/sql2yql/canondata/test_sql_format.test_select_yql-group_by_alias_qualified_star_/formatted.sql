/* custom error: must either be a key column in GROUP BY */
PRAGMA YqlSelect = 'force';

SELECT
    t.*
FROM (
    VALUES
        (1)
) AS t (
    a
)
GROUP BY
    a AS c
;
