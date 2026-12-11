PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, AVG(f) AS a FROM `/Root/floats` GROUP BY k ORDER BY k
