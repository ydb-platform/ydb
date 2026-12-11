--!syntax_v1

SELECT * FROM SecondaryComplexKeys VIEW Index;

INSERT INTO SecondaryComplexKeys (Key, Fk1, Fk2, Value) VALUES
    (8u, 8u, "Fk8", "Payload8");

DELETE FROM SecondaryComplexKeys ON (Key) VALUES (8u);

SELECT * FROM SecondaryComplexKeys VIEW Index;
