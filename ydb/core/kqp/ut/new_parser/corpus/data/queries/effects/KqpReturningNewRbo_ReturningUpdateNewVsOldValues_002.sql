UPDATE `/Root/SecondaryKeys` SET Value = "New" WHERE Key = 1
RETURNING Key, Fk, Value;
