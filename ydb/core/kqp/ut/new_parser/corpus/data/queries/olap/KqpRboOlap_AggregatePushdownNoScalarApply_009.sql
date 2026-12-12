PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT AVG(level), SUM(level), COUNT(*) FROM `/Root/olapStore/olapTable`
