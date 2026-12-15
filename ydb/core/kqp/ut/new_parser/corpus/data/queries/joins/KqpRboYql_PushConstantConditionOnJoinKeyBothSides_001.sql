select t1.a, t1.b
from `/Root/t1` as t1
 join `/Root/t2` as t2 on t1.a = t2.a
 where t1.a == 1;
