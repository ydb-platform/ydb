PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptimizerHints = 'JoinType(t1 t2 Shuffle)';
select count(*)
from `/Root/t1` as t1
inner join `/Root/t2` as t2 on t1.a = t2.b;
