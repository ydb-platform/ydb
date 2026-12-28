--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";

SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable`
WHERE `uid` = "x" LIMIT 10
