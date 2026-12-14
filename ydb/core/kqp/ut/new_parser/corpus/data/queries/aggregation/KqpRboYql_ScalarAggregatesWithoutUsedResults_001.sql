PRAGMA YqlSelect = 'force';
SELECT 1 AS one FROM (SELECT COUNT(*) AS c FROM `/Root/t1`);
