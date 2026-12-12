--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

SELECT DISTINCT JSON_VALUE(json_payload, "$.\"a.b.c\"") AS jsonDoc
FROM (SELECT level, json_payload FROM `/Root/olapStore/olapTable` WHERE level = 3)
LIMIT 100
