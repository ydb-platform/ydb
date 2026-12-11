PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 OR `uid` = "uid_3000003" ORDER BY `timestamp`
