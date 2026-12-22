PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT AVG(level) FROM `/Root/olapStore/olapTable`
