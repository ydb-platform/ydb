PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select t1.d + 1 as k from `/Root/t1` as t1 group by t1.d + 1 order by k;
