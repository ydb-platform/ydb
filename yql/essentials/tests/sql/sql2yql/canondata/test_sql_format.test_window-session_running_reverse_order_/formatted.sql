$input = [
    <|grp: 'a', ts: 2|>,
    <|grp: 'b', ts: 1|>,
    <|grp: 'a', ts: 10|>,
    <|grp: 'a', ts: 1|>,
    <|grp: 'b', ts: 4|>,
];

SELECT
    grp,
    ts,
    SessionStart() OVER w AS session_start,
    SUM(ts) OVER w AS running_sum
FROM
    AS_TABLE($input)
WINDOW
    w AS (
        PARTITION BY
            grp,
            SessionWindow(ts, 5)
        ORDER BY
            ts DESC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
ORDER BY
    grp,
    ts
;
