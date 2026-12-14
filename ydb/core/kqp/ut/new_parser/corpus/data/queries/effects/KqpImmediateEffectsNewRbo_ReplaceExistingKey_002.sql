--!syntax_v1

SELECT * FROM TestImmediateEffects;
REPLACE INTO TestImmediateEffects (Key, Value) VALUES (1u, "SomeValue1");
SELECT * FROM TestImmediateEffects;
