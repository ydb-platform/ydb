PRAGMA YqlSelect = 'force';

SELECT
    l.id AS id,
    EXISTS (
        SELECT
            s.v
        FROM
            AS_TABLE([<|v: 1|>]) AS s
        WHERE
            s.v == l.id
    ) AS hit
FROM
    AS_TABLE([<|id: 1|>, <|id: 2|>]) AS l
LEFT JOIN
    AS_TABLE([<|k: 1|>, <|k: 1|>]) AS r
ON
    l.id == r.k
ORDER BY
    id
;

SELECT
    r.id AS id,
    EXISTS (
        SELECT
            s.v
        FROM
            AS_TABLE([<|v: 1|>]) AS s
        WHERE
            s.v == r.id
    ) AS hit
FROM
    AS_TABLE([<|k: 1|>, <|k: 1|>]) AS l
RIGHT JOIN
    AS_TABLE([<|id: 1|>, <|id: 2|>]) AS r
ON
    l.k == r.id
ORDER BY
    id
;
