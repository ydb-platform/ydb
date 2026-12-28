--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";

SELECT DISTINCT JSON_VALUE(payload, "$.k") AS jsonDoc
FROM (
    SELECT b, payload FROM `/Root/foo_json_distinct_extract` WHERE b = 11
)
LIMIT 10
