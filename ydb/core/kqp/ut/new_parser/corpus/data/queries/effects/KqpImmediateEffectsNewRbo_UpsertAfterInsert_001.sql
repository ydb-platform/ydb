--!syntax_v1

INSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "Three");
UPSERT INTO TestImmediateEffects (Key, Value) VALUES (3u, "NewValue3");

SELECT * FROM TestImmediateEffects;
