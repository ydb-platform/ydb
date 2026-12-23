PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 OR NOT(`level` = 2 AND `uid` = "uid_3000002") ORDER BY `timestamp`
