SELECT t1.a FROM `/Root/t1` AS t1
WHERE NOT EXISTS (SELECT 1 FROM `/Root/t2` AS t2
                  WHERE t2.e == t1.e AND t2.a != t1.a AND t2.a <= 5)
ORDER BY t1.a;
