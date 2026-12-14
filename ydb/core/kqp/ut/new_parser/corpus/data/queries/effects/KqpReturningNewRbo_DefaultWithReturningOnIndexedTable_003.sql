UPSERT INTO `/Root/TestDefaults` (Key, Fk, Value) VALUES (1, 10, "existing_value") RETURNING Key, Fk, Value;
