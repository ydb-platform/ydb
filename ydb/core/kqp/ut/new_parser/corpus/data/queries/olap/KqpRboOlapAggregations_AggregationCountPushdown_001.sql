--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT
    COUNT(level)
FROM `/Root/olapStore/olapTable`
