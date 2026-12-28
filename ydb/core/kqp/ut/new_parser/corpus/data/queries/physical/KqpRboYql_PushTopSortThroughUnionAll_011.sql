PRAGMA YqlSelect = "force"; select a from (select a, b from (select a, b from `/Root/olap1` order by a desc limit 1) union all select a, b from `/Root/olap2`) order by a limit 2;
