$input = [
    <|grp: NULL, value: 3|>,
    <|grp: 'a', value: 4|>,
    <|grp: NULL, value: 1|>,
    <|grp: 'b', value: 0|>,
    <|grp: 'a', value: 4|>,
];

SELECT
    grp,
    value,
    SUM(value) OVER w AS partition_sum
FROM
    AS_TABLE($input)
WINDOW
    w AS (
        PARTITION BY
            grp
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
ORDER BY
    grp,
    value
;
