--!syntax_v1

SELECT * FROM TestImmediateEffects WHERE Key = 100u;

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (1u, "Value1Modified");
