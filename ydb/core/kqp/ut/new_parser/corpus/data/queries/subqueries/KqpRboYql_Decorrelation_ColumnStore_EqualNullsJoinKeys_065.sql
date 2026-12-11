SELECT t1.a FROM `/Root/t1` AS t1
WHERE EXISTS (SELECT * FROM `/Root/t2` AS t2
              WHERE t2.b == t1.b AND t2.a != t1.a)
  AND NOT EXISTS (SELECT * FROM `/Root/t3` AS t3
                  WHERE t3.b == t1.b AND t3.a != t1.a AND t3.c > 4)
ORDER BY t1.a;
