SELECT count(t1.b), t1.a as a FROM `/Root/t1` as t1
group by rollup(t1.a)
order by a;
