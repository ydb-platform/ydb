PRAGMA Kikimr.OptEnableOlapPushdown = "false";
PRAGMA YqlSelect = 'force';
SELECT t1.a, t1.b, t2.a, t2.b FROM `/Root/t1` as t1 inner join `/Root/t2` as t2 on t1.a = t2.a and t2.b > 2 order by t1.a, t2.a;
