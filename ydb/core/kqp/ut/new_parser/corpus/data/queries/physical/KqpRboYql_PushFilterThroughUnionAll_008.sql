PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2`) where b = (select min(b) from `/Root/olap1`) order by a;
