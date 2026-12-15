--!syntax_v1

SELECT * FROM SecondaryKeys VIEW Index;

INSERT INTO SecondaryKeys (Key, Fk, Value) VALUES
    (10u, 10u, "Payload10");

UPSERT INTO SecondaryKeys (Key, Fk, Value) VALUES
    (20u, 20u, "Payload20");

SELECT * FROM SecondaryKeys VIEW Index;

UPDATE SecondaryKeys ON (Key, Fk) VALUES
    (20u, 21u);

UPDATE SecondaryKeys SET Fk = 20u WHERE Key = 20u;

SELECT * FROM SecondaryKeys VIEW Index;

DELETE FROM SecondaryKeys ON (Key) VALUES (20u);

DELETE FROM SecondaryKeys ON (Key) VALUES (10u);

SELECT * FROM SecondaryKeys VIEW Index;
