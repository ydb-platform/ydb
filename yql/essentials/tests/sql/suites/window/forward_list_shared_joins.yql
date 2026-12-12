$input = AsList(AsStruct(1 AS key, 10 AS value));

$windowed = (
    SELECT
        key,
        min(value) OVER (
            PARTITION BY
                key
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS value
    FROM
        AS_TABLE($input)
);

$only_left = (
    SELECT
        left.*
    FROM
        AS_TABLE($input) AS left
    LEFT ONLY JOIN
        $windowed AS right
    ON
        left.key == right.key AND left.value == right.value
);

$only_right = (
    SELECT
        right.*
    FROM
        $windowed AS right
    LEFT ONLY JOIN
        AS_TABLE($input) AS left
    ON
        left.key == right.key AND left.value == right.value
);

SELECT
    *
FROM
    $only_left
UNION ALL
SELECT
    *
FROM
    $only_right
;
