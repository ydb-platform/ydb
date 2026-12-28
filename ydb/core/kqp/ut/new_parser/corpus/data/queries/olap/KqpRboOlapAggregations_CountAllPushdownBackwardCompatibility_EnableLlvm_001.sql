--!syntax_v1
PRAGMA Kikimr.EnableLlvm = "true";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT
    COUNT(*)
FROM `/Root/olapStore/olapTable`
