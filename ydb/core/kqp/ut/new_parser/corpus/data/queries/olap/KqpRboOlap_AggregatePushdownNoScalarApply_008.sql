PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT COUNT(*), SUM(level), MIN(level) FROM `/Root/olapStore/olapTable`
