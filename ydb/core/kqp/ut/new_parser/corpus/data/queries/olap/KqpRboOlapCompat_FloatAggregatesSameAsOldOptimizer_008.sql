PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MIN(g) AS mn, MAX(g) AS mx FROM `/Root/foo` GROUP BY k
