SELECT t1.b as b, t1.c as c, grouping(t1.c) as gc,
       rank() over (partition by grouping(t1.c) order by sum(t1.a) desc) as rnk
FROM `/Root/t1` as t1
group by rollup(t1.b, t1.c)
order by gc, rnk;
