PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA YqlSelect = 'force';

SELECT a, JSON_VALUE(jsonDoc, "$.\"a.b.c\"") as result, JSON_VALUE(jsonDoc1, "$.\"x\"") as result1 FROM `/Root/foo`
where b > 10
order by a;
