SELECT count(t1.a), t1.b as b, t1.c as c, grouping(t1.b) as gb, grouping(t1.c) as gc,
       grouping(t1.b, t1.c) as gbc
FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c)
order by b, c;
