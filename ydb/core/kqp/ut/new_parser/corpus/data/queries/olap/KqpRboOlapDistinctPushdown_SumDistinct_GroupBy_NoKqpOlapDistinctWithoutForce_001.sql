--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

SELECT `resource_id`, SUM(DISTINCT `level`) AS s
FROM `/Root/olapStore/olapTable`
GROUP BY `resource_id`
