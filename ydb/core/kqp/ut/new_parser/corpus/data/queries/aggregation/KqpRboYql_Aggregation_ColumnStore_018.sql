PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select count(*) from `/Root/t1` as t1 group by t1.b + 1 order by t1.b + 1;
