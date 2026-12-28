SELECT t1.a, t2.a FROM 
(SELECT * FROM `/Root/t1` as t1
WHERE t1.a < 3) as t1 full outer join 
(SELECT * FROM `/Root/t2` as t2
WHERE t2.a > 2) as t2 on t1.a = t2.a order by t1.a, t2.a;
