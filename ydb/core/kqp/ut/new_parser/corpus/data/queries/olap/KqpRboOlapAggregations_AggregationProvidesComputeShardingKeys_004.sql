PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level
