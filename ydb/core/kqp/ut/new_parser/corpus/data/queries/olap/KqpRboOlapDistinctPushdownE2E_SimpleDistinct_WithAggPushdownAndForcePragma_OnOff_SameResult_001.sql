--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "5";
SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable` LIMIT 5
