SELECT count(t1.a), t1.b as b, t1.c as c FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c)
order by b, c;
