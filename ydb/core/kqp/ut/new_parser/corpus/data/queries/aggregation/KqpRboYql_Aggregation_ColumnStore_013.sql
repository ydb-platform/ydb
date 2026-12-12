select sum(t1.b) as sumb from `/Root/t1` as t1 group by t1.b order by sumb;
