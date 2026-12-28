PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/nullable` union all select a, b from `/Root/olap1`) where b is null order by a;
