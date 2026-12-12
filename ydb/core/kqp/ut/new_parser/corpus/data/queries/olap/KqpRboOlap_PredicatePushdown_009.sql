PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 AND `uid` = "uid_3000003" ORDER BY `timestamp`
