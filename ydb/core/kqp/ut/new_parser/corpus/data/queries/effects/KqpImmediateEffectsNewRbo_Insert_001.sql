--!syntax_v1

SELECT * FROM TestImmediateEffects;
INSERT INTO TestImmediateEffects (Key, Value) VALUES
    (3u, "Three"),
    (4u, "Four");

SELECT * FROM TestImmediateEffects;
