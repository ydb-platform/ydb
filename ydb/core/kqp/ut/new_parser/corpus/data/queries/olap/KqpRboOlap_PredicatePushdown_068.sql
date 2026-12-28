PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE `level` IS NULL XOR `message` IS NULL ORDER BY `timestamp`
