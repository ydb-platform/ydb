PRAGMA OrderedColumns;

$left = AsList(<|key: 0, lv: NULL|>, <|key: 1, lv: 'left'|>, <|key: NULL, lv: 'null-left'|>);
$right = AsList(<|key: 0, rv: 'right'|>, <|key: 2, rv: NULL|>, <|key: NULL, rv: 'null-right'|>);

SELECT
    rv,
    Coalesce(l.key, r.key) AS merged_key,
    lv,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($left) AS l
INNER JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;

SELECT
    rv,
    Coalesce(l.key, r.key) AS merged_key,
    lv,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($left) AS l
LEFT JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;

SELECT
    rv,
    Coalesce(l.key, r.key) AS merged_key,
    lv,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($left) AS l
RIGHT JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;

SELECT
    rv,
    Coalesce(l.key, r.key) AS merged_key,
    lv,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;
