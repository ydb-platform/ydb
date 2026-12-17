PRAGMA YqlSelect = 'force';
select t1.a from `/Root/t1` as t1
union all
select t2.a from `/Root/t2` as t2;
