PRAGMA YqlSelect = 'force';
select sum(distinct t1.b), sum(t1.b) from `/Root/t1` as t1;
