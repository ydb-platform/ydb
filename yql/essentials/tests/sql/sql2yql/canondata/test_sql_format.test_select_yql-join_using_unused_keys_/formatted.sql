PRAGMA YqlSelect = 'force';

$left = AsList(<|key: AsTuple(0, 0), part: 0, lv: 'left'|>);
$right = AsList(<|key: AsTuple(0), part: 0, rv: 'right'|>);

SELECT
    lv,
    rv
FROM
    AS_TABLE($left) AS l
LEFT JOIN
    AS_TABLE($right) AS r
USING (key);

$input = AsList(<|key: 0|>, <|key: 1|>, <|key: 1|>);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($input) AS l
JOIN
    AS_TABLE($input) AS r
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
    lv,
    rv
FROM
    AS_TABLE($left) AS l
RIGHT JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    lv,
    rv
FROM
    AS_TABLE($left) AS l
INNER JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    lv,
    rv
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    lv,
    rv
;

SELECT
    part,
    lv,
    rv
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING (key, part)
ORDER BY
    lv,
    rv
;
