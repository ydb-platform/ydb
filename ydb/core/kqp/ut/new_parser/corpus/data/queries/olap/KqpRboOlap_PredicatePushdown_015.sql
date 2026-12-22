PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (`level`, `uid`, `resource_id`) != (Int32("0"), "uid_3000001", "10011") ORDER BY `timestamp`
