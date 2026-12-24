PRAGMA YqlSelect = 'force';
PRAGMA CheckedOps = 'true';

$rows = AsList(
    AsStruct(1 AS id, Int64('9223372036854775807') AS value, TRUE AS accepted),
    AsStruct(2 AS id, Int64('1') AS value, TRUE AS accepted),
    AsStruct(3 AS id, Int64('2') AS value, FALSE AS accepted)
);

SELECT
    SumIf(value, accepted) AS overflow_sum,
    SumIf(value, id == 1) AS maximum_sum,
    SumIf(value + Int64('1'), id == 1) AS expression_overflow_sum,
    SumIf(value, FALSE) AS no_matches_sum
FROM
    AS_TABLE($rows)
;

SELECT
    id,
    SumIf(value, accepted) OVER running AS overflow_sum,
    SumIf(value, accepted) OVER moving AS moving_sum
FROM
    AS_TABLE($rows)
WINDOW
    running AS (
        ORDER BY
            id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    moving AS (
        ORDER BY
            id
        ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
    )
ORDER BY
    id
;
