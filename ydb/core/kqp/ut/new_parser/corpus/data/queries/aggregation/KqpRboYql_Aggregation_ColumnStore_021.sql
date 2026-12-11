PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select sum(t1.c + 2) as sum0 from `/Root/t1` as t1 group by t1.b + t1.a order by sum0;
