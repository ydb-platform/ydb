select sum(t1.a) as suma from `/Root/t1` as t1 group by t1.b, t1.c order by suma;
