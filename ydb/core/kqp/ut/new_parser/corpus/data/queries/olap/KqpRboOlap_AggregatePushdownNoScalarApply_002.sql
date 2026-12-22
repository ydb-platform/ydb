PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT AVG(f) FROM `/Root/floats`
