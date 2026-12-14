PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 OR `level` = 2 OR `level` = 1 ORDER BY `timestamp`
