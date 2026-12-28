PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
SELECT MIN(optional_float), MAX(optional_float), COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates`
