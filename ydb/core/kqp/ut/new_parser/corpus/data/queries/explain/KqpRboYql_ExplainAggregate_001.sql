PRAGMA YqlSelect = 'force';
select t1.b, sum(t1.a) as total_price, count(t1.a) as cnt
from `/Root/t1` as t1
group by t1.b;
