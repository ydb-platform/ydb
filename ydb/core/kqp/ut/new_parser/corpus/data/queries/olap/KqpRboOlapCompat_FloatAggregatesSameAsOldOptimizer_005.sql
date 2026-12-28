PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(g) AS mn, MAX(g) AS mx FROM `/Root/foo`
