--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

SELECT `resource_id`, COUNT(DISTINCT `level`) AS c
FROM `/Root/olapStore/olapTable`
GROUP BY `resource_id`
