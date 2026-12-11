--!syntax_v1

SELECT * FROM TestImmediateEffects;
INSERT INTO TestImmediateEffects (Key, Value) VALUES
    (2u, "SomeValue");

SELECT * FROM TestImmediateEffects;
