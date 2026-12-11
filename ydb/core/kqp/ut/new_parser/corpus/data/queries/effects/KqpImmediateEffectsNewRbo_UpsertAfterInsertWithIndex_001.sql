--!syntax_v1

INSERT INTO SecondaryComplexKeys (Key, Fk1, Fk2, Value) VALUES
    (8u, 8u, "Fk8", "Payload8");

UPSERT INTO SecondaryComplexKeys (Key, Fk1, Fk2) VALUES
    (8u, 8u, "Fk9");

SELECT Fk1, Fk2, Key, Value FROM SecondaryComplexKeys VIEW Index;
