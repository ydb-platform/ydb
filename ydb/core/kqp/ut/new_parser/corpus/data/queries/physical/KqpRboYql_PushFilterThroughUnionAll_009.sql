PRAGMA YqlSelect = "force"; select count(*) as c from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2`) where b = 10;
