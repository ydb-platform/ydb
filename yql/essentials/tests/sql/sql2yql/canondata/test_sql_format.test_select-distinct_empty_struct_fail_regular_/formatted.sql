PRAGMA EmptyStructDistinctFix = 'fail';

SELECT DISTINCT
    *
FROM
    AS_TABLE(AsList(AsStruct(1 AS x), AsStruct(1 AS x)))
;

SELECT
    COUNT(*)
FROM
    AS_TABLE(AsList(AsStruct()))
WHERE
    FALSE
;
