PRAGMA ydb.CostBasedOptimizationLevel='0';
PRAGMA ydb.HashJoinMode='grace';


SELECT t1.a, t2.a FROM `/Root/t1` as t1 inner join `/Root/t2` as t2 on t1.a = t2.a and t1.b = 2 order by t1.a, t2.a;
