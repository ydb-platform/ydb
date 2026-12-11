pragma YqlSelect = "force";
select distinct (t1.b + 1) as res from `/Root/t1` as t1 order by res;
