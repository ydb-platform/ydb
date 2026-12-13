PRAGMA YqlSelect = "force"; select a as x, b, c + 1 as d from `/Root/olap` order by x, b limit 2;
