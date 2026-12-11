PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Udf(String::StartsWith)(`uid`,  "UI") ORDER BY `timestamp`
