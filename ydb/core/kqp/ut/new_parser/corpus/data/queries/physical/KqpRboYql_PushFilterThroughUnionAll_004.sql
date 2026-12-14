PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/nullable` union all select a, b from `/Root/olap1`) where b = 10 order by a;
