SELECT count(t1.a), t1.b as b, t1.c as c, t1.d as d, t1.e as e FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c, t1.d, t1.e)
order by b, c, d, e;
