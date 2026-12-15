SELECT t1.id FROM `/Root/t1` AS t1
WHERE EXISTS (SELECT * FROM `/Root/t1` AS t3
              WHERE t3.a == t1.a AND t3.b != t1.b AND t3.c > t1.c)
ORDER BY t1.id;
