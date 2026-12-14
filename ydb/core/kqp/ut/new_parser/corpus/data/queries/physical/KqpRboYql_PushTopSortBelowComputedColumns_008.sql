PRAGMA YqlSelect = "force"; select a, b, c + 1 as d from `/Root/row` order by a, b, d limit 3;
