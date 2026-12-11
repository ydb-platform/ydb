--!syntax_v1

INSERT INTO SecondaryKeys (Key, Fk, Value) VALUES
    (6u, 6u, "Payload6");

UPSERT INTO SecondaryKeys (Key, Fk, Value) VALUES
    (6u, 60u, "Payload60");

SELECT Fk, Key, Value FROM SecondaryKeys VIEW Index;
