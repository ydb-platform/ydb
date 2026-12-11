PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE NOT(LENGTH(`uid`) > 0 OR `resource_id` = "10001") ORDER BY `timestamp`
