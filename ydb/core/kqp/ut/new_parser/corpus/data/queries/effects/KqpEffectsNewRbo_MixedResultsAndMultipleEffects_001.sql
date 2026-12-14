DECLARE $key AS Uint64;
SELECT Key, Value FROM EffectsOrder;
UPSERT INTO EffectsOrder (Key, Value) VALUES ($key, "first");
UPSERT INTO EffectsOrder (Key, Value) VALUES (2u, "second");
SELECT Key, Value FROM EffectsOrder WHERE Key = $key;
UPDATE EffectsOrder SET Value = "updated" WHERE Key = $key;
DELETE FROM EffectsOrder WHERE Key = 2u;
SELECT Key, Value FROM EffectsOrder ORDER BY Key;
