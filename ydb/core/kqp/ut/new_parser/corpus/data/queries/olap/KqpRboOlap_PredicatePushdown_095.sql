PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE LENGTH(`message`) > 1037 ORDER BY `timestamp`
