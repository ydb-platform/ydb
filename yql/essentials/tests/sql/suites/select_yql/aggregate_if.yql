PRAGMA YqlSelect = 'force';

$rows = AsList(
    AsStruct(1 AS id, 1 AS key, Just(2) AS value, Just(TRUE) AS accepted),
    AsStruct(2 AS id, 1 AS key, Just(4) AS value, Just(FALSE) AS accepted),
    AsStruct(3 AS id, 1 AS key, Just(8) AS value, Nothing(Bool?) AS accepted),
    AsStruct(4 AS id, 2 AS key, Nothing(Int32?) AS value, Just(TRUE) AS accepted),
    AsStruct(5 AS id, 2 AS key, Just(6) AS value, Just(TRUE) AS accepted)
);

SELECT
    EnsureType(SumIf(value, accepted), Int64?) AS conditional_sum,
    EnsureType(AvgIf(value, accepted), Double?) AS conditional_avg,
    SumIf(0, TRUE) AS zero_sum,
    AvgIf(0, TRUE) AS zero_avg,
    SumIf(value, FALSE) AS no_matches_sum,
    AvgIf(value, FALSE) AS no_matches_avg,
    SumIf(value, Nothing(Bool?)) AS null_predicate_sum,
    AvgIf(value, Nothing(Bool?)) AS null_predicate_avg,
    SumIf(value, accepted AND value IS NULL) AS all_null_sum,
    AvgIf(value, accepted AND value IS NULL) AS all_null_avg
FROM
    AS_TABLE($rows)
;

SELECT
    SumIf(CAST(value AS Uint32), accepted) AS unsigned_sum,
    SumIf(CAST(value AS Decimal (10, 2)), accepted) AS decimal_sum,
    AvgIf(CAST(value AS Decimal (10, 2)), accepted) AS decimal_avg,
    SumIf(Interval('P1D'), accepted) AS interval_sum,
    AvgIf(Interval('P1D'), accepted) AS interval_avg
FROM
    AS_TABLE($rows)
;

SELECT
    key,
    SumIf(source.value + 1, source.accepted AND source.id > 0) AS conditional_sum,
    AvgIf(source.value, source.accepted) AS conditional_avg
FROM
    AS_TABLE($rows) AS source
GROUP BY
    key
HAVING
    SumIf(value, accepted) > 0
ORDER BY
    AvgIf(value, accepted)
;

SELECT
    SumIf(value, accepted) AS conditional_sum,
    AvgIf(value, accepted) AS conditional_avg
FROM
    AS_TABLE($rows)
WHERE
    FALSE
;

SELECT
    SumIf(left_source.value, right_source.accepted) AS conditional_sum,
    AvgIf(left_source.value, right_source.accepted) AS conditional_avg
FROM
    AS_TABLE($rows) AS left_source
JOIN
    AS_TABLE($rows) AS right_source
ON
    left_source.id == right_source.id
;

SELECT
    SumIf(Ensure(value, value != 0, 'payload evaluated for a rejected row'), value != 0) AS conditional_sum,
    AvgIf(Ensure(value, value != 0, 'payload evaluated for a rejected row'), value != 0) AS conditional_avg
FROM (
    VALUES
        (0),
        (1)
) AS source (
    value
);
