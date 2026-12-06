--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (4u, "Value4");

SELECT * FROM TestImmediateEffects ORDER BY Key;
