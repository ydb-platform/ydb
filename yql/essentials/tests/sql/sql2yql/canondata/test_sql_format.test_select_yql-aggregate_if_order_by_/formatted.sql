PRAGMA YqlSelect = 'force';

$rows = AsList(
    AsStruct(1 AS id, 1 AS key, Just(2) AS value, Just(TRUE) AS accepted),
    AsStruct(2 AS id, 1 AS key, Just(4) AS value, Just(FALSE) AS accepted),
    AsStruct(3 AS id, 1 AS key, Just(8) AS value, Nothing(Bool?) AS accepted),
    AsStruct(4 AS id, 2 AS key, Nothing(Int32?) AS value, Just(TRUE) AS accepted),
    AsStruct(5 AS id, 2 AS key, Just(6) AS value, Just(TRUE) AS accepted)
);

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
