PRAGMA EmptyStructDistinctFix = 'legacy';

SELECT
    COUNT(*)
FROM (
    SELECT DISTINCT
        *
    FROM
        AS_TABLE(AsList(AsStruct()))
    WHERE
        FALSE
);
