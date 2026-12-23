PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 AND `uid` = "uid_3000000" ORDER BY `timestamp`
