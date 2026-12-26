PRAGMA YqlSelect = 'force';

SELECT
    EXISTS (
        SELECT
            s.v
        FROM
            AS_TABLE([<|v: 1|>]) AS s
        WHERE
            Ensure(s.v, s.v != l.id, 'empty cross join evaluated') > 0
    ) AS hit
FROM
    AS_TABLE([<|id: 1|>]) AS l
CROSS JOIN (
    SELECT
        id
    FROM
        AS_TABLE([<|id: 0|>]) AS t
    WHERE
        id == 1
) AS r;
