PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `resource_id` != "10001" XOR "XXX" == "YYY" ORDER BY `timestamp`
