PRAGMA Kikimr.OptEnableOlapPushdown = 'true';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Udf(String::_yql_AsciiContainsIgnoreCase)(`uid`,  "UI") ORDER BY `timestamp`
