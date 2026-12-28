UPSERT INTO EffectsIndex (Key, Value, Payload) VALUES (1u, "old", "payload");
REPLACE INTO EffectsIndex (Key, Value) VALUES (1u, "new");
SELECT Key, Value, Payload FROM EffectsIndex VIEW ByValue;
SELECT Key, Value FROM EffectsIndex VIEW ByValue;
SELECT Key FROM EffectsIndex VIEW ByValue WHERE Value = "old";
