PRAGMA YqlSelect = 'force';
SELECT id + 1 AS next_id
FROM `/Root/foo`
WHERE b > 10
LIMIT 3;
