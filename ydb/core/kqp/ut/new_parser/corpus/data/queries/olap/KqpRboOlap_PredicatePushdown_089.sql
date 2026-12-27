PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE CAST("2" As Int32) >= `level` ORDER BY `timestamp`
