select sum(t1.a) + 1, t1.b from `/Root/t1` as t1 group by t1.b order by t1.b;
