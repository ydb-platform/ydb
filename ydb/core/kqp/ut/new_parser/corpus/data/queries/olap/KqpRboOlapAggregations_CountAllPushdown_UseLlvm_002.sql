--!syntax_v1
PRAGMA ydb.UseLlvm = "false";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT
    COUNT(*)
FROM `/Root/olapStore/olapTable`
