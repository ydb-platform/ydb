--!syntax_v1

REPLACE INTO TestImmediateEffects (Key, Value) VALUES (5u, "Five");
REPLACE INTO TestImmediateEffects (Key, Value) VALUES (6u, "Six");
REPLACE INTO TestImmediateEffects (Key, Value) VALUES (7u, "Seven");

SELECT * FROM TestImmediateEffects;
