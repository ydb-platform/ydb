PRAGMA YqlSelect = "force"; select b, count(*) as c from `/Root/olap` group by b order by b limit 2 offset 1;
