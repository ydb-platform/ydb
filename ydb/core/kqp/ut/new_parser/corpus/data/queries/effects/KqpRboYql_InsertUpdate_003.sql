--PRAGMA YqlSelect = "disable";
DELETE FROM dst ON
SELECT id, v
FROM src;
