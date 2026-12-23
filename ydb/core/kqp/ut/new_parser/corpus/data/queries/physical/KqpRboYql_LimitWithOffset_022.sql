PRAGMA YqlSelect = "force"; select a from (select a from `/Root/olap` order by a limit 5 offset 1) order by a desc limit 2 offset 1;
