PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA YqlSelect = 'force';

SELECT a, JSON_VALUE(jsonDoc,"$.\"a.b.c\"") as result FROM `/Root/foo`
where b > 10
order by a;
