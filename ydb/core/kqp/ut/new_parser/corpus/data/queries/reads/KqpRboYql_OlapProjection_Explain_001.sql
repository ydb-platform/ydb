PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA YqlSelect = 'force';

SELECT a, (JSON_VALUE(jsonDoc, "$.\"a.b.c\"") in ["a1", "a3", "a4"]) as col1, CAST(JSON_VALUE(jsonDoc1, "$.\"a\"") as Double) as col2
FROM `/Root/foo`
ORDER BY a;
