PRAGMA YqlSelect = 'force';

SELECT
    Key,
    key
FROM (
    VALUES
        (1, 10)
) AS l (
    Key,
    key
)
JOIN (
    VALUES
        (1, 10)
) AS r (
    Key,
    key
)
ON
    l.Key == r.Key AND l.key == r.key
;
