PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (`level`, `uid`, `resource_id`) != (Int32("1"), "uid_3000001", "10001") ORDER BY `timestamp`
