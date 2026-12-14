PRAGMA YqlSelect = "force"; select a, a + 1 as c from `/Root/olap` order by a + 1 limit 2 offset 1;
