SELECT count(t1.a), t1.b as b, grouping(t1.b) as g FROM `/Root/t1` as t1
group by rollup(t1.b)
order by b;
