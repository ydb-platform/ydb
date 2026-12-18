--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES (5u, "Five");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (6u, "Six");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (7u, "Seven");

SELECT * FROM TestImmediateEffects;
