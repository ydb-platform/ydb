--!syntax_v1

SELECT * FROM TestImmediateEffects WHERE Key = 1u;
UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (1u, "NewValue11");
