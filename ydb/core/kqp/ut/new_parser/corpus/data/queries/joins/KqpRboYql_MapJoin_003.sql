PRAGMA ydb.HashJoinMode='map';
PRAGMA ydb.CostBasedOptimizationLevel='0';


SELECT t1.a, t2.c FROM `/Root/t1` as t1 inner join `/Root/t2` as t2 on t1.a = t2.c order by t1.a, t2.c;
