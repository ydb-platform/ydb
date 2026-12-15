--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "computed";
PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";

SELECT DISTINCT (b + 1) AS computed
FROM `/Root/foo_unresolvable_distinct` LIMIT 10
