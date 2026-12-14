PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT COUNT(*), COUNT(level), SUM(level), AVG(level), MIN(level), MAX(level)
FROM `/Root/olapStore/olapTable`
