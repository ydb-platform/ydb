pragma YqlSelect = "force";
select distinct (t1.a + t1.b) as res from `/Root/t1` as t1 order by res;
