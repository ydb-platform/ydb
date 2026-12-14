PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;
select t1.b, t2.c from `/Root/t1` as t1, `/Root/t2` as t2 where t1.b = t2.b group by t1.b, t2.c order by t1.b limit 100;
