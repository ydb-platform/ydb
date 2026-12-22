PRAGMA YqlSelect = "force"; select a from (select a, b from (select a, b from `/Root/olap1` order by a limit 1) union all select a, b from `/Root/olap2`) where b = 20 order by a;
