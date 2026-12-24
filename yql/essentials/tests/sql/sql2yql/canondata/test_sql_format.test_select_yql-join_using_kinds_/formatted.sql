PRAGMA YqlSelect = 'force';

$left = AsList(
    <|key: Just(0), lv: NULL|>, <|key: Just(1), lv: 'l1'|>,
    <|key: Just(1), lv: 'l1b'|>, <|key: Just(2), lv: NULL|>,
    <|key: Nothing(Int32?), lv: 'ln'|>
);

$right = AsList(
    <|key: Just(0), rv: 'r0'|>, <|key: Just(1), rv: NULL|>,
    <|key: Just(1), rv: 'r1b'|>, <|key: Just(3), rv: NULL|>,
    <|key: Nothing(Int32?), rv: 'rn'|>
);

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key,
    lv,
    rv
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
    key,
    l.key AS left_key,
    r.key AS right_key,
    lv,
    rv
FROM
    AS_TABLE($left) AS l
LEFT OUTER JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key,
    lv,
    rv
FROM
    AS_TABLE($left) AS l
RIGHT OUTER JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;

SELECT
    key,
    l.key AS left_key,
    r.key AS right_key,
    lv,
    rv
FROM
    AS_TABLE($left) AS l
FULL OUTER JOIN
    AS_TABLE($right) AS r
USING (key)
ORDER BY
    left_key,
    right_key,
    lv,
    rv
;
