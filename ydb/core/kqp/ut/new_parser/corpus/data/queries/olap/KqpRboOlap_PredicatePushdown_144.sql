PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (`level`, `uid`, `resource_id`) >= (Int32("1"), "uid_3000001", "10002") ORDER BY `timestamp`
