SELECT t1.a AS t1_a, t.a AS t_a, t.b AS t_b, t.c AS t_c
FROM `/Root/t1` AS t1
JOIN `/Root/t4` AS t
  ON t1.a = t.b
WHERE t.c = 0 AND t.d = 7
ORDER BY t_a;
