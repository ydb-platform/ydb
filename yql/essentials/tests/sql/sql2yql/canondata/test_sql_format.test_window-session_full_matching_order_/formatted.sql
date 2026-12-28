$input = [
    <|grp: 'a', ts: 2, value: 30|>,
    <|grp: 'b', ts: 1, value: 7|>,
    <|grp: 'a', ts: NULL, value: 11|>,
    <|grp: 'a', ts: 10, value: 5|>,
    <|grp: 'a', ts: 1, value: 20|>,
];

SELECT
    grp,
    ts,
    SessionStart() OVER w AS session_start,
    SUM(value) OVER w AS session_sum
FROM
    AS_TABLE($input)
WINDOW
    w AS (
        PARTITION BY
            grp,
            SessionWindow(ts, 5)
        ORDER BY
            ts
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
ORDER BY
    grp,
    ts
;
