--PRAGMA YqlSelect = "disable";
UPDATE dst ON
SELECT id, v
FROM src;
