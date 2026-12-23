PRAGMA YqlSelect = 'force';

$input = AsList(
    <|id: 0, `_alias_l.id`: 1|>, <|id: 0, `_alias_l.id`: 1|>,
    <|id: NULL, `_alias_l.id`: NULL|>
);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($input) AS l
JOIN
    AS_TABLE($input) AS r
USING (id, `_alias_l.id`);

SELECT
    id,
    `_alias_l.id`,
    l.id AS left_id,
    r.id AS right_id
FROM
    AS_TABLE($input) AS l
FULL JOIN
    AS_TABLE($input) AS r
USING (id, `_alias_l.id`);
