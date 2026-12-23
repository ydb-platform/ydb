PRAGMA YqlSelect = 'force';

$rows = AsList(
    AsStruct(1 AS key, Just(1.0) AS value),
    AsStruct(1 AS key, Just(1.0) AS value),
    AsStruct(1 AS key, Just(1.0) AS value),
    AsStruct(2 AS key, Just(9.0) AS value),
    AsStruct(2 AS key, Just(11.0) AS value),
    AsStruct(2 AS key, Nothing(Double?) AS value)
);

SELECT
    key,
    Median(value) AS median,
    Percentile(value + 1.0, 0.5) AS percentile
FROM
    AS_TABLE($rows)
GROUP BY
    key
HAVING
    Median(value) > 0.0
ORDER BY
    Percentile(value, 0.5)
;
