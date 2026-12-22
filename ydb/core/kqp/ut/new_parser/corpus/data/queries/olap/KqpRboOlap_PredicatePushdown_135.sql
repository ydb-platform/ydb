PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Abs(`level` - 3) >= 1 ORDER BY `timestamp`
