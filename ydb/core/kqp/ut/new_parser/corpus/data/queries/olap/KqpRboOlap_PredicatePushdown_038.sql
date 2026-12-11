PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` IS NOT NULL AND `message` IS NULL ORDER BY `timestamp`
