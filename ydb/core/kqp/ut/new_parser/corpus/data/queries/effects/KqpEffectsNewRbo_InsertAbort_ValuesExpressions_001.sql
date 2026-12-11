DECLARE $key AS Uint32;
DECLARE $value AS String;
INSERT INTO `/Root/TwoShard` (Value2, Value1, Key) VALUES
    (NULL, $value, $key), (42, $value || "bar", $key + 1u);
