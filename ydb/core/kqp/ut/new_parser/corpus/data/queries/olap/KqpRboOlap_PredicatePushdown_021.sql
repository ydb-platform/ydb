PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` = 0 AND "uid_3000000" = `uid` ORDER BY `timestamp`
