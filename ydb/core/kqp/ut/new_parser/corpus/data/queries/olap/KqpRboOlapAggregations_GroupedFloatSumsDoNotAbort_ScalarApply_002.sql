PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, SUM(f) AS s FROM `/Root/floats` GROUP BY k ORDER BY k
