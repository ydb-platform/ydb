--!syntax_v1

UPDATE TestImmediateEffects ON (Key, Value) VALUES
    (1u, "Updated3"),
    (2u, "Updated4");

UPDATE TestImmediateEffects ON (Key, Value) VALUES
    (1u, "Updated5");

SELECT * FROM TestImmediateEffects;
