--!syntax_v1
PRAGMA Kikimr.EnableLlvm = "false";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT
    COUNT(*)
FROM `/Root/olapStore/olapTable`
