select t1.b, sum(t1.c) from `/Root/t1` as t1 group by t1.b order by t1.b;
