SELECT count(t1.a + 1) + 2, t1.b as b FROM `/Root/t1` as t1
group by rollup(t1.b)
order by b;
