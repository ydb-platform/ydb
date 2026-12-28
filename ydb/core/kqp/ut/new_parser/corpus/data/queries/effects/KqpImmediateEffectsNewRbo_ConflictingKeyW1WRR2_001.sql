--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (1u, "NewValue1");
SELECT * FROM TestImmediateEffects WHERE Key = 1u;
