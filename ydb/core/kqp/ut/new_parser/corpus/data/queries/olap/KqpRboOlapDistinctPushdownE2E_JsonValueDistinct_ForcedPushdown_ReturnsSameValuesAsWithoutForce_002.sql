--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

SELECT DISTINCT JSON_VALUE(payload, "$.\"a.b.c\"") AS jsonDoc
FROM `/Root/foo_json_exec_distinct` LIMIT 10
