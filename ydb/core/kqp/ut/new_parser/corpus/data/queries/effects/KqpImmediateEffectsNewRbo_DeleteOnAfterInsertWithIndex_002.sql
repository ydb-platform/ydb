--!syntax_v1

SELECT * FROM SecondaryKeys;

INSERT INTO SecondaryKeys (Key, Fk, Value) VALUES
    (6u, 6u, "Payload6");

DELETE FROM SecondaryKeys ON (Key) VALUES (6u);

SELECT * FROM SecondaryKeys;
