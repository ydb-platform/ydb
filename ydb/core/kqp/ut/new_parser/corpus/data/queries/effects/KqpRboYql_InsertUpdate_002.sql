--PRAGMA YqlSelect = "disable";
INSERT INTO dst (id, v)
SELECT id, v
FROM src;
