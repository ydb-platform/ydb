--!syntax_v1

UPSERT INTO TestImmediateEffects (Key, Value) VALUES (1u, "SomeValue11");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (2u, "SomeValue2");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (2u, "SomeValue22");

SELECT * FROM TestImmediateEffects;
