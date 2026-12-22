--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

PRAGMA Kikimr.OptForceOlapPushdownDistinct = "msg";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";

SELECT SUM(DISTINCT `level`) FROM `/Root/olapStore/olapTable`
