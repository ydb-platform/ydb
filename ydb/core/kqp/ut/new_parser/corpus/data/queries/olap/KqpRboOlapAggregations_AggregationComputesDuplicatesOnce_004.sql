PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";SELECT SUM(level) AS a, SUM(level) AS b, COUNT(level) AS c FROM `/Root/olapStore/olapTable`
