PRAGMA YqlSelect = 'force';
select t1.a, t1.b
from `/Root/t1` as t1
order by t1.a desc, t1.b asc
limit 5;
