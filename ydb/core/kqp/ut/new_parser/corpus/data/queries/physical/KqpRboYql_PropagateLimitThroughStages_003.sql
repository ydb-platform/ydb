PRAGMA YqlSelect = "force";
select t1.a from `/Root/t1` as t1 where t1.b = 10 limit 1;
