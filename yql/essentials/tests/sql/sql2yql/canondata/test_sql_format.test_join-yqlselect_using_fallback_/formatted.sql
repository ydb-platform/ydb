PRAGMA YqlSelect = 'auto';
PRAGMA OrderedColumns;

$left = AsList(<|key: 0, lv: 'l0'|>, <|key: 1, lv: 'l1'|>);
$right = AsList(<|key: 0, rv: 'r0'|>, <|key: 2, rv: 'r2'|>);

SELECT
    *
WITHOUT
    l.lv
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    key
;

$input = AsList(<|key: 0|>, <|key: 1|>);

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

$left = AsList(<|key: AsTuple(0, 0), lv: 'left'|>);
$right = AsList(<|key: AsTuple(0), rv: 'right'|>);

SELECT
    lv,
    rv
FROM
    AS_TABLE($left) AS l
LEFT JOIN
    AS_TABLE($right) AS r
USING (key);

$left = AsList(<|key: 0|>, <|key: 1|>, <|key: NULL|>);
$right = AsList(<|key: 0|>, <|key: 2|>, <|key: NULL|>);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
LEFT SEMI JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
RIGHT SEMI JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
LEFT ONLY JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
RIGHT ONLY JOIN
    AS_TABLE($right) AS r
USING (key);

SELECT
    COUNT(*) AS matches
FROM
    AS_TABLE($left) AS l
EXCLUSION JOIN
    AS_TABLE($right) AS r
USING (key);
