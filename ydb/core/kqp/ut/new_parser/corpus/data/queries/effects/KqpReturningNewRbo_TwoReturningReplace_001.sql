REPLACE INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES (1, 1, "Payload1") RETURNING Key, Fk, Value;
REPLACE INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES (1, 2, "Payload2") RETURNING Key, Fk, Value;
