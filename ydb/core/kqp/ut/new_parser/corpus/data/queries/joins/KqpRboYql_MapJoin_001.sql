PRAGMA ydb.HashJoinMode='map';
PRAGMA ydb.CostBasedOptimizationLevel='0';


SELECT t1.a FROM `/Root/t1` as t1 where t1.a in (select t2.c from `/Root/t2` as t2) order by t1.a;
