PRAGMA YqlSelect = 'force';
select t1.a
from `/Root/t1` as t1
where t1.a = (select max(t2.a) from `/Root/t2` as t2);
