--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "0";

SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable` LIMIT 10
