PRAGMA YqlSelect = 'force';

$empty = ListCreate(Struct<key: Int32, lv: String>);
$nonempty = AsList(<|key: 0, rv: 'r0'|>);

SELECT
    key,
    l.lv,
    r.rv
FROM
    AS_TABLE($empty) AS l
INNER JOIN
    AS_TABLE($nonempty) AS r
USING (key);

SELECT
    key,
    l.lv,
    r.rv
FROM
    AS_TABLE($empty) AS l
RIGHT JOIN
    AS_TABLE($nonempty) AS r
USING (key);

SELECT
    key,
    l.lv,
    r.rv
FROM
    AS_TABLE($nonempty) AS r
LEFT JOIN
    AS_TABLE($empty) AS l
USING (key);

SELECT
    key,
    l.lv,
    r.rv
FROM
    AS_TABLE($empty) AS l
FULL JOIN
    AS_TABLE($nonempty) AS r
USING (key);

SELECT
    key,
    l.lv,
    r.rv
FROM
    AS_TABLE($empty) AS l
FULL JOIN
    AS_TABLE(ListCreate(Struct<key: Int32, rv: String>)) AS r
USING (key);
