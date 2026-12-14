SELECT count(distinct t1.c), t1.b as b FROM `/Root/t1` as t1
group by rollup(t1.b)
order by b;
