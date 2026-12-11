PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (LENGTH(`uid`) > 2 AND `resource_id` = "10001") OR `resource_id` = "10002" ORDER BY `timestamp`
