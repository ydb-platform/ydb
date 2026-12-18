PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT MAX(double_value), COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates`
