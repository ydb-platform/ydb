PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` IS NOT NULL AND `message` IS NOT NULL ORDER BY `timestamp`
