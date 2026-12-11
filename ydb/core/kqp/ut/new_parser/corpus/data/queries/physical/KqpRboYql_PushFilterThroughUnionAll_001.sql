PRAGMA YqlSelect = "force"; select c from (select b, count(*) as c from `/Root/nullable` group by b union all select b, count(*) as c from `/Root/olap1` group by b) where b = 10;
