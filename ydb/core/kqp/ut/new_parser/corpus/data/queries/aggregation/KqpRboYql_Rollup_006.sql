SELECT count(t1.a), t1.b as b, t1.c as c, t1.d as d FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c, t1.d)
order by b, c, d;
