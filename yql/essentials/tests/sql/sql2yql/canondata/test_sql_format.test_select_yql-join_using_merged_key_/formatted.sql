PRAGMA YqlSelect = 'force';

$input = AsList(<|key: 0|>, <|key: 1|>);

$left = AsList(
    <|key: -1, lv: 9|>, <|key: 0, lv: 1|>, <|key: 1, lv: 2|>,
    <|key: 1, lv: 3|>, <|key: 2, lv: 4|>
);

$right = AsList(<|key: -1|>, <|key: 0|>, <|key: 1|>, <|key: 1|>, <|key: 2|>);

SELECT
    key,
    SUM(l.lv) AS total,
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
JOIN
    AS_TABLE($right) AS r
USING (key)
WHERE
    key >= 0
GROUP BY
    key
HAVING
    key < 2
ORDER BY
    key DESC
;

SELECT
    -key AS key
FROM
    AS_TABLE($input) AS l
JOIN
    AS_TABLE($input) AS r
USING (key)
GROUP BY
    key
ORDER BY
    key
;
