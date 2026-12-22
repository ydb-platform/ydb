/* custom error:DISTINCT on rows without columns changes behavior in language version 2026.03 */
PRAGMA EmptyStructDistinctFix = 'fail';

SELECT
    *
FROM
    AS_TABLE(AsList(AsStruct()))
UNION
SELECT
    *
FROM
    AS_TABLE(AsList(AsStruct()))
;
