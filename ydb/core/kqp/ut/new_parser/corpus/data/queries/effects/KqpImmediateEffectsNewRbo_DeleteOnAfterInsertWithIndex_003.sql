--!syntax_v1

SELECT * FROM SecondaryWithDataColumns VIEW Index;

INSERT INTO SecondaryWithDataColumns (Key, Index2, Value) VALUES
    ("Primary2", "Secondary2", "Value2");

DELETE FROM SecondaryWithDataColumns ON (Key) VALUES ("Primary2");

SELECT * FROM SecondaryWithDataColumns VIEW Index;
