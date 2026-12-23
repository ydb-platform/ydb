SELECT t1.a FROM `/Root/t1` as t1
WHERE NOT EXISTS (SELECT 1 FROM `/Root/t2` as t2 RIGHT JOIN `/Root/t3` as t3 ON t2.a == t3.a
                  WHERE t2.c == t1.a)
ORDER BY t1.a;
