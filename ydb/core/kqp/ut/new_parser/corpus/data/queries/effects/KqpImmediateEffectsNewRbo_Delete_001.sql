--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "Three"),
    (4u, "Four");

DELETE FROM TestImmediateEffects WHERE Key > 3;
DELETE FROM TestImmediateEffects WHERE Key < 3;

SELECT * FROM TestImmediateEffects;
