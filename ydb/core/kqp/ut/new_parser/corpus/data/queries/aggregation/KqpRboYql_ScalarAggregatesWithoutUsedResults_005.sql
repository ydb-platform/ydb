PRAGMA YqlSelect = 'force';
SELECT t1.a FROM `/Root/t1` AS t1 WHERE NOT EXISTS (SELECT MAX(t2.b) FROM `/Root/t2` AS t2 WHERE t2.a = t1.a) ORDER BY t1.a;
