--!syntax_v1

REPLACE INTO TestImmediateEffects (Key, Value) VALUES (1u, "SomeValue11");
REPLACE INTO TestImmediateEffects (Key, Value) VALUES (2u, "SomeValue2");
REPLACE INTO TestImmediateEffects (Key, Value) VALUES (2u, "SomeValue22");

SELECT * FROM TestImmediateEffects;
