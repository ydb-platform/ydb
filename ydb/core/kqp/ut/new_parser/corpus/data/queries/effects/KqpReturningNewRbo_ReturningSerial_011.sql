--!syntax_v1
INSERT INTO ReturningTable (value) VALUES(2) RETURNING key, value;
INSERT INTO ReturningTableExtraValue (value) VALUES(3) RETURNING key, value;
