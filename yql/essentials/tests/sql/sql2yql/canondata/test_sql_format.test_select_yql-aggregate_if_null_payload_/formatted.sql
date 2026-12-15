/* custom error: Expected data or optional of data */
PRAGMA YqlSelect = 'force';

SELECT
    SumIf(NULL, TRUE),
    AvgIf(NULL, TRUE)
FROM (
    VALUES
        (1)
) AS source (
    value
);
