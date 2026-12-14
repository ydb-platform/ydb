--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";

SELECT DISTINCT JSON_VALUE(payload, "$.\"a.b.c\"") AS jsonDoc
FROM `/Root/foo_json_exec_distinct` LIMIT 10
