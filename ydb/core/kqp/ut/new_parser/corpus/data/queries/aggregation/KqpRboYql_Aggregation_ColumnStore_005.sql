select t1.b, min(t1.a) from `/Root/t1` as t1 group by t1.b order by t1.b;
