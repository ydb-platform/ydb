--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";

SELECT DISTINCT JSON_VALUE(payload, "$.\"a.b.c\"") AS jsonDoc
FROM `/Root/foo_json_distinct_filter`
WHERE b = 11 AND JSON_VALUE(payload, "$.queue") = "q2"
LIMIT 10
