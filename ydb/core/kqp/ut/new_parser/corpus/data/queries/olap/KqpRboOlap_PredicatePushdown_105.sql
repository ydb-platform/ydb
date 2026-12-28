PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (Int32("1"), "uid_3000001", "10001") = (`level`, `uid`, `resource_id`) ORDER BY `timestamp`
