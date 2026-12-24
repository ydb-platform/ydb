PRAGMA YqlSelect = 'force';

$narrow = AsList(<|key: 0|>, <|key: 1|>);
$wide = AsList(<|key: Int64('0')|>, <|key: Int64('2147483648')|>);
$nullable = AsList(<|key: 0|>, <|key: 2|>, <|key: NULL|>);
$nullableWide = AsList(<|key: Int64('0')|>, <|key: Int64('2147483648')|>, <|key: NULL|>);
$nulls = AsList(<|key: NULL|>);

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($narrow) AS l
INNER JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($narrow) AS l
LEFT JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($narrow) AS l
RIGHT JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($narrow) AS l
FULL JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
INNER JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
LEFT JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
RIGHT JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
FULL JOIN
    AS_TABLE($wide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($wide) AS l
INNER JOIN
    AS_TABLE($nullable) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($wide) AS l
LEFT JOIN
    AS_TABLE($nullable) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($wide) AS l
RIGHT JOIN
    AS_TABLE($nullable) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($wide) AS l
FULL JOIN
    AS_TABLE($nullable) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
INNER JOIN
    AS_TABLE($nullableWide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
LEFT JOIN
    AS_TABLE($nullableWide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
RIGHT JOIN
    AS_TABLE($nullableWide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nullable) AS l
FULL JOIN
    AS_TABLE($nullableWide) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nulls) AS l
INNER JOIN
    AS_TABLE($nulls) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nulls) AS l
LEFT JOIN
    AS_TABLE($nulls) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nulls) AS l
RIGHT JOIN
    AS_TABLE($nulls) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key
FROM
    AS_TABLE($nulls) AS l
FULL JOIN
    AS_TABLE($nulls) AS r
USING (key)
ORDER BY
    left_key,
    right_key
;
