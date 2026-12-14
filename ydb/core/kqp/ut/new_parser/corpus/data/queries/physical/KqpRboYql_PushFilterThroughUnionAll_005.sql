PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/olap1` union all select a, b from `/Root/nullable`) where b is null order by a;
