PRAGMA YqlSelectAllowUnnamedGroupByExpr;
select
       sum(case when t1.a > 0
            then 1
            else 0 end) +
       sum(case when t1.a < 0
            then 1
            else 0 end) + 1, sum(t1.a) as r, t1.b + 2 as group_key from `/Root/t1` as t1 group by t1.b + 2 order by r;
