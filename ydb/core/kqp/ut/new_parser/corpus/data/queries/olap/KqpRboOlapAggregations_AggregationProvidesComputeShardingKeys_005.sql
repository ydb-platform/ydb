PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";SELECT level, MAX(LENGTH(message)) AS m FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level
