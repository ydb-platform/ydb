PRAGMA ydb.CostBasedOptimizationLevel='0';
PRAGMA ydb.HashJoinMode='grace';


SELECT t1.a, t2.a, t3.a FROM `/Root/t1` as t1 left join `/Root/t2` as t2 on t1.a = t2.a left join `/Root/t3` as t3 on t2.a = t3.a and t3.b = 2 order by t1.a, t2.a, t3.b;
