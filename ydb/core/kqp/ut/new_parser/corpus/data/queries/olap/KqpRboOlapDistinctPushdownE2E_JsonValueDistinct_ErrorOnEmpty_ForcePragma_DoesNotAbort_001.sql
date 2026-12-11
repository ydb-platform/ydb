--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";

SELECT DISTINCT JSON_VALUE(payload, "$.\"a.b.c\"" ERROR ON EMPTY) AS jsonDoc
FROM `/Root/foo_json_returning_force` LIMIT 10
