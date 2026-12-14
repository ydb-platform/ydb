PRAGMA YqlSelect = 'force';

SELECT
    id,
    SumIf(value, accepted) OVER running AS running_sum,
    AvgIf(value, accepted) OVER running AS running_avg,
    SumIf(value, accepted) OVER moving AS moving_sum,
    AvgIf(value, accepted) OVER moving AS moving_avg,
    SumIf(value, accepted) OVER next_row AS next_sum,
    AvgIf(value, accepted) OVER next_row AS next_avg
FROM (
    VALUES
        (1, 1, 2, Just(TRUE)),
        (2, 1, 4, Just(FALSE)),
        (3, 1, 8, Nothing(Bool?)),
        (4, 1, NULL, Just(TRUE)),
        (5, 1, 6, Just(TRUE)),
        (6, 2, 10, Just(FALSE))
) AS source (
    id,
    key,
    value,
    accepted
)
WINDOW
    running AS (
        PARTITION BY
            key
        ORDER BY
            id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    moving AS (
        PARTITION BY
            key
        ORDER BY
            id
        ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
    ),
    next_row AS (
        PARTITION BY
            key
        ORDER BY
            id
        ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING
    )
ORDER BY
    id
;
