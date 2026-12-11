PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `message` IS NOT NULL ORDER BY `timestamp`
