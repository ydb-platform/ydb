--!syntax_v1

INSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Three");
INSERT INTO TestImmediateEffects (Key, Value) VALUES (4u, "Four");

UPDATE TestImmediateEffects SET Value = "Updated2" WHERE Key = 2;
UPDATE TestImmediateEffects SET Value = "Updated3" WHERE Key = 3;

SELECT * FROM TestImmediateEffects;
