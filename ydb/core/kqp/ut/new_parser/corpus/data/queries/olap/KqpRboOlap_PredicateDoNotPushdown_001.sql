PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `timestamp` >= CAST(3000001U AS Timestamp) ORDER BY `timestamp`
