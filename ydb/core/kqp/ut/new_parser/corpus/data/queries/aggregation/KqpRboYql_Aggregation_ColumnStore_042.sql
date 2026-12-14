PRAGMA YqlSelect = 'force';
select sum(distinct t1.a), sum(t1.a) from `/Root/t1` as t1;
