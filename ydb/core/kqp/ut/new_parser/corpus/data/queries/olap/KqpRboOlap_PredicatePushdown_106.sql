PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 1 ORDER BY `timestamp`
