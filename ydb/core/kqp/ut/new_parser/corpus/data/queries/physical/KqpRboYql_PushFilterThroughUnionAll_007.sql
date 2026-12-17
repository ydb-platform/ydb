PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2` union all select a, b from `/Root/nullable`) where b = 10 order by a;
