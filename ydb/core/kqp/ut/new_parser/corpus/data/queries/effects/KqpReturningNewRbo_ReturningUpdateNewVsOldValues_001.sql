UPDATE `/Root/SecondaryKeys` SET Fk = 20 WHERE Key = 1
RETURNING Key, Fk, Value;
