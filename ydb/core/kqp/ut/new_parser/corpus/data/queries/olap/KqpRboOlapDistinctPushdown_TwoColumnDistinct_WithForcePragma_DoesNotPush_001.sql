--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";

SELECT DISTINCT `level`, `resource_id` FROM `/Root/olapStore/olapTable` LIMIT 10
