PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT SUM(optional_float), COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates` GROUP BY group_key ORDER BY cnt
