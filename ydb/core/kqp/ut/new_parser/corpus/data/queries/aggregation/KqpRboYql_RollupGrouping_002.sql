SELECT sum(t1.a), t1.b as b, t1.c as c, grouping(t1.b) + grouping(t1.c) as loch
FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c)
order by loch desc, b, c;
