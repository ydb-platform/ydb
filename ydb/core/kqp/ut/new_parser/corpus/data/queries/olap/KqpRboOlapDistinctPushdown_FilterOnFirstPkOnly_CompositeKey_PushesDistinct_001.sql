--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";
PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";

SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromSeconds(100) AND `timestamp` < DateTime::FromSeconds(200)
LIMIT 100
