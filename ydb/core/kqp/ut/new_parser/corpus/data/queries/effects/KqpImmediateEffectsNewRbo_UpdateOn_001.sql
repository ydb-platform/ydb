--!syntax_v1

SELECT * FROM TestImmediateEffects;
UPDATE TestImmediateEffects ON (Key, Value) VALUES
    (1u, "Updated1"),
    (2u, "Updated2");

SELECT * FROM TestImmediateEffects;
