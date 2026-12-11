PRAGMA YqlSelect = 'force';
select max(distinct t1.a), min(distinct t1.b) from `/Root/t1` as t1;
