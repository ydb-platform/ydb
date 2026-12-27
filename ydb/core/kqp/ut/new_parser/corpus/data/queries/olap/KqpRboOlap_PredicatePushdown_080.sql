PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Udf(String::Contains)(`uid`,  "UI") ORDER BY `timestamp`
