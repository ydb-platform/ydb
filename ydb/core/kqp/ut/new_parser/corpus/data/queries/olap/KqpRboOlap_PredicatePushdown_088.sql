PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 AND NOT(`uid` = "uid_3000000" OR `uid` = "uid_3000002") ORDER BY `timestamp`
