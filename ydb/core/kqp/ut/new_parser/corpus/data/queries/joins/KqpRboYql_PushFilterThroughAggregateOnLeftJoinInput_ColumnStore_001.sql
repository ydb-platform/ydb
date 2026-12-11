PRAGMA YqlSelect = 'force';
DECLARE $p AS Int64;
SELECT s.cnt
FROM (
    SELECT COUNT(*) AS cnt
    FROM `/Root/t1`
) AS s
WHERE $p > 100;
