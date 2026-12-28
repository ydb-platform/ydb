PRAGMA YqlSelect = 'force';

SELECT
    a
FROM (
    VALUES
        (2),
        (1)
) AS x (
    a
)
ORDER BY
    a
LIMIT 1, 2;
