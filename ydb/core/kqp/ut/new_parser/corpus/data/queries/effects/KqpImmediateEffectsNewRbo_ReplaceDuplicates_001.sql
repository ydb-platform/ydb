--!syntax_v1

SELECT * FROM TestImmediateEffects;
REPLACE INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "SomeValue1"),
    (3u, "SomeValue2");

SELECT * FROM TestImmediateEffects;
