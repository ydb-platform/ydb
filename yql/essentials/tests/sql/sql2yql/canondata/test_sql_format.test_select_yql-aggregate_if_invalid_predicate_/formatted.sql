/* custom error: uncompatible coalesce types */
PRAGMA YqlSelect = 'force';

SELECT
    SumIf(value, value)
FROM (
    VALUES
        (1)
) AS source (
    value
);
