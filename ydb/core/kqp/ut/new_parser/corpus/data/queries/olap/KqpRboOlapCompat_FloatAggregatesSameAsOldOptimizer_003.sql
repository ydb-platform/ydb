PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MAX(g) AS mx, SUM(v) AS s FROM `/Root/foo` GROUP BY k
