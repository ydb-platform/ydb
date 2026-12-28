PRAGMA YqlSelect = 'force';

$left = AsList(<|key: 0, lv: 'l0'|>, <|key: 1, lv: 'l1'|>);
$right = AsList(<|key: 0, rv: 'r0'|>, <|key: 2, rv: 'r2'|>);
$extra = AsList(<|key: 0, ev: 'e0'|>, <|key: 2, ev: 'e2'|>);

SELECT
    key,
    joined.key AS left_key,
    e.key AS right_key,
    lv,
    rv,
    ev
FROM (
    SELECT
        key,
        l.lv AS lv,
        r.rv AS rv
    FROM
        AS_TABLE($left) AS l
    FULL JOIN
        AS_TABLE($right) AS r
    USING (key)
) AS joined
JOIN
    AS_TABLE($extra) AS e
USING (key)
ORDER BY
    left_key,
    right_key
;
