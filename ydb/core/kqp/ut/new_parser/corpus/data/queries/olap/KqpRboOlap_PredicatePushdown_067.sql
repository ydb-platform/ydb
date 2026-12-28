PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE Udf(String::_yql_AsciiStartsWithIgnoreCase)(`uid`,  "UI") ORDER BY `timestamp`
