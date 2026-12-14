select sum(t1.a), min(t1.b), t1.b from `/Root/t1` as t1 group by t1.b;
