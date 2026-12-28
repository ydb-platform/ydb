PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select sum(t1.c) as sum0, t1.b, t1.c from `/Root/t1` as t1 group by t1.b, t1.c order by sum0;
