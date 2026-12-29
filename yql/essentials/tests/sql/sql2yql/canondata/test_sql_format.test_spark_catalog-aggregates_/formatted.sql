PRAGMA YqlSelect = 'force';

SELECT
    name
FROM
    SparkFunctions()
WHERE
    is_aggregate
ORDER BY
    name
;
