PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MIN(d) AS mn, MAX(d) AS mx FROM `/Root/foo` GROUP BY k
