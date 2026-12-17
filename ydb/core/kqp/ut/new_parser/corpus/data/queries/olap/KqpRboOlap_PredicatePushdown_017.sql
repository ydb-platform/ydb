PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `uid` LIKE "uid%001" ORDER BY `timestamp`
