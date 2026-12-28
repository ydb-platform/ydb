PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level HAVING COUNT(*) > 50 ORDER BY level
