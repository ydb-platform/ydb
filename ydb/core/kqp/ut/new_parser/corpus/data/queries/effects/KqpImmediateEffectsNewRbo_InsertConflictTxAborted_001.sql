--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "Value3"),
    (101u, "Value101");

INSERT INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "NewValue3"),
    (201u, "Value201");
