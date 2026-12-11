--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "Value3"),
    (101u, "Value101"),
    (201u, "Value201");

SELECT * FROM TestImmediateEffects ORDER BY Key;

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (4u, "Value4"),
    (101u, "NewValue101");
