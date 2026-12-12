PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";SELECT level, COUNT(*) AS c, COUNT(*) AS d FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level
