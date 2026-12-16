PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select sum(t1.c) as sum0, t1.b + 1, t1.c + 2 from `/Root/t1` as t1 group by t1.b + 1, t1.c + 2 order by sum0;
