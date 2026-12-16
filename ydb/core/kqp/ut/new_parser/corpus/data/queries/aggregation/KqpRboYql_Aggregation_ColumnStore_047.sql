PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select sum(t1.c) as sum0, sum(t1.a + 3) as sum1 from `/Root/t1` as t1 group by t1.b + 1 order by sum0;
