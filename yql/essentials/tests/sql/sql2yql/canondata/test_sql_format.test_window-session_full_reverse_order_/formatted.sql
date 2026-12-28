SELECT
    ts,
    SessionStart() OVER w AS session_start,
    SUM(ts) OVER w AS session_sum
FROM
    AS_TABLE([<|ts: 2|>, <|ts: 10|>, <|ts: 1|>])
WINDOW
    w AS (
        PARTITION BY
            SessionWindow(ts, 5)
        ORDER BY
            ts DESC
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
ORDER BY
    ts
;
