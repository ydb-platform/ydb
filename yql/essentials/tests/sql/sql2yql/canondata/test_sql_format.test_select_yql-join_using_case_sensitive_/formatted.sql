PRAGMA YqlSelect = 'force';

$left = AsList(<|key: 0, Key: 0|>, <|key: 1, Key: 2|>);
$right = AsList(<|key: 0, Key: 0|>, <|key: 1, Key: 3|>);

SELECT
    `Key`,
    l.key AS left_lower,
    r.key AS right_lower
FROM
    AS_TABLE($left) AS l
JOIN
    AS_TABLE($right) AS r
USING (`Key`);

SELECT
    key,
    l.`Key` AS left_upper,
    r.`Key` AS right_upper
FROM
    AS_TABLE($left) AS l
JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    key
;

SELECT
    key,
    `Key`,
    l.key AS left_key,
    r.key AS right_key,
    l.`Key` AS left_upper,
    r.`Key` AS right_upper
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING (key, `Key`)
ORDER BY
    left_key,
    right_key,
    left_upper,
    right_upper
;
