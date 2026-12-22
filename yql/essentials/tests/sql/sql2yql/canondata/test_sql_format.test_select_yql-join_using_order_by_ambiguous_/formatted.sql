/* custom error: Column reference is ambiguous: id */
PRAGMA YqlSelect = 'force';

$input = AsList(<|id: 0|>);

SELECT
    l.id AS left_id
FROM
    AS_TABLE($input) AS l
JOIN
    AS_TABLE($input) AS r
USING (id)
ORDER BY
    id
;
