PRAGMA YqlSelect = 'force';

$key = 'key';
$subkey = 'sub key';

$left = AsList(
    <|key: Just(0), `sub key`: Just(0), lv: 'l00'|>,
    <|key: Just(1), `sub key`: Just(1), lv: 'l11'|>,
    <|key: Just(1), `sub key`: Just(2), lv: 'l12'|>,
    <|key: Nothing(Int32?), `sub key`: Just(1), lv: 'ln1'|>,
    <|key: Just(1), `sub key`: Nothing(Int32?), lv: 'l1n'|>
);

$right = AsList(
    <|key: Just(0), `sub key`: Just(0), rv: 'r00'|>,
    <|key: Just(1), `sub key`: Just(1), rv: 'r11'|>,
    <|key: Just(1), `sub key`: Just(3), rv: 'r13'|>,
    <|key: Nothing(Int32?), `sub key`: Just(1), rv: 'rn1'|>,
    <|key: Just(1), `sub key`: Nothing(Int32?), rv: 'r1n'|>
);

SELECT
    key,
    `sub key` AS subkey,
    l.key AS left_key,
    r.key AS right_key,
    l.`sub key` AS left_subkey,
    r.`sub key` AS right_subkey,
    lv,
    rv
FROM
    AS_TABLE($left) AS l
FULL JOIN
    AS_TABLE($right) AS r
USING ($subkey, key)
ORDER BY
    left_key,
    right_key,
    left_subkey,
    right_subkey,
    lv,
    rv
;

$input = AsList(<|key: 0|>, <|key: 1|>);

SELECT
    key
FROM
    AS_TABLE($input) AS l
JOIN
    AS_TABLE($input) AS r
USING (key, key, $key);
