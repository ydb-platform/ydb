PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Re2::Match('uid.*')(`uid`) ORDER BY `timestamp`
