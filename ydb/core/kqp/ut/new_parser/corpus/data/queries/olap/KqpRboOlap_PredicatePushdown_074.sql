PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Udf(String::EndsWith)(`uid`,  "UI") ORDER BY `timestamp`
