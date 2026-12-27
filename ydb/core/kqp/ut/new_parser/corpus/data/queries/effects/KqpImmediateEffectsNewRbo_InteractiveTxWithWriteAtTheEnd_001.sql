--!syntax_v1

SELECT * FROM TestImmediateEffects ORDER BY Key;

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (4u, "Value4");
