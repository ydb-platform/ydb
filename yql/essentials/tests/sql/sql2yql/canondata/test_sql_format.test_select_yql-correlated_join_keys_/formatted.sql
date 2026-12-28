PRAGMA YqlSelect = 'force';

SELECT
    l.id AS lid,
    r.id AS rid,
    EXISTS (
        SELECT
            s.v
        FROM
            AS_TABLE([<|v: 1|>]) AS s
        WHERE
            Ensure(s.v, l.id == r.id, 'unmatched pair evaluated') > 0
    ) AS hit
FROM
    AS_TABLE([<|id: 1|>, <|id: 1|>, <|id: 2|>]) AS l
INNER JOIN
    AS_TABLE([<|id: 1|>, <|id: 2|>]) AS r
ON
    l.id == r.id
ORDER BY
    lid,
    rid
;
