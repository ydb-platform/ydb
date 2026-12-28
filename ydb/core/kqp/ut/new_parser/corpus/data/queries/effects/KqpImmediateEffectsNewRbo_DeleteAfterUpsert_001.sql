--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Three");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (4u, "Four");

DELETE FROM TestImmediateEffects WHERE Key = 2;
DELETE FROM TestImmediateEffects WHERE Key = 3;

SELECT * FROM TestImmediateEffects;

UPSERT INTO TestImmediateEffects (Key, Value) VALUES (2u, "Value2");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Value3");

SELECT * FROM TestImmediateEffects;
