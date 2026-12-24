PRAGMA YqlSelect = 'force';
select count(*)
from `/Root/t1` as t1
inner join `/Root/t2` as t2 on t1.a = t2.b;
