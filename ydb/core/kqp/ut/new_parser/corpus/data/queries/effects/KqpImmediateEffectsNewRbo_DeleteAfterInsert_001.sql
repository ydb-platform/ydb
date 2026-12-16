--!syntax_v1

INSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Three");
INSERT INTO TestImmediateEffects (Key, Value) VALUES (4u, "Four");

DELETE FROM TestImmediateEffects WHERE Key = 2;
DELETE FROM TestImmediateEffects WHERE Key = 3;

SELECT * FROM TestImmediateEffects;

INSERT INTO TestImmediateEffects (Key, Value) VALUES (2u, "Two");
INSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Three");

SELECT * FROM TestImmediateEffects;
