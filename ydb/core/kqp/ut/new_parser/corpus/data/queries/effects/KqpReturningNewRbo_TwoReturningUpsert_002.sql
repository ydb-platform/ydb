UPSERT INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES (1, 1, "Payload1") RETURNING Key, Fk, Value;
UPSERT INTO `/Root/SecondaryKeys` (Key, Fk) VALUES (1, 2) RETURNING Key, Fk, Value;
