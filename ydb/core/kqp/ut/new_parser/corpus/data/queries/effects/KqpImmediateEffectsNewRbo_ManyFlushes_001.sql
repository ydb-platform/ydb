--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES (5u, "Five");
SELECT * FROM TestImmediateEffects;
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (6u, "Six");
SELECT * FROM TestImmediateEffects;
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (7u, "Seven");
SELECT * FROM TestImmediateEffects;
