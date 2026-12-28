PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE (`level`, `uid`) != (Int32("1"), NULL) ORDER BY `timestamp`
