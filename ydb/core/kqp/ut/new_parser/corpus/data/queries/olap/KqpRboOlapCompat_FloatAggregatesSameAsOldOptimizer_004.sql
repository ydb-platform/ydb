PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(d) AS mn, MAX(d) AS mx FROM `/Root/foo`
