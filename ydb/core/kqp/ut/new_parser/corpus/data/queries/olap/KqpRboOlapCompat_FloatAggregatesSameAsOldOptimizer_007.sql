PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(d) AS mn, SUM(v) AS s FROM `/Root/foo`
