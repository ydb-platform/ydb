PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT SUM(float_value), AVG(unsigned_value), COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates` GROUP BY group_key ORDER BY cnt
