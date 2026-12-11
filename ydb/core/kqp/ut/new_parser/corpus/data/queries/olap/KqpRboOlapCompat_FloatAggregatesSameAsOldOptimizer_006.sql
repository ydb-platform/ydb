PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, SUM(iv) AS s FROM `/Root/foo` GROUP BY k
