PRAGMA YqlSelect = "force"; select a, b, c + 1 as d from `/Root/olap` where c > 3 order by a, b limit 2;
