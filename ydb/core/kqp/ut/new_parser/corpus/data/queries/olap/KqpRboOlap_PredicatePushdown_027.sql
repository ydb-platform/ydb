PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE "XXX" == "YYY" OR `resource_id` != "10001" ORDER BY `timestamp`
