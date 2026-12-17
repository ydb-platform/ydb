--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable` LIMIT 5
