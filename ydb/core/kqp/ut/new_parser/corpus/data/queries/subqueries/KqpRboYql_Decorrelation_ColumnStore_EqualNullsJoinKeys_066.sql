SELECT t1.a FROM `/Root/t1` as t1
WHERE EXISTS (SELECT 1 FROM `/Root/t2` as t2 RIGHT JOIN `/Root/t3` as t3 ON t2.b == t3.b
              WHERE t3.a == t1.e)
ORDER BY t1.a;
