--!syntax_v1
PRAGMA ydb.UseLlvm = "true";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT
    COUNT(*)
FROM `/Root/olapStore/olapTable`
