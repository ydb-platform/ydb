/* custom error:DISTINCT on rows without columns changes behavior in language version 2026.03 */
PRAGMA YqlSelect = 'force';
PRAGMA EmptyStructDistinctFix = 'fail';

SELECT DISTINCT
    *
FROM
    AS_TABLE(AsList(AsStruct()))
;
