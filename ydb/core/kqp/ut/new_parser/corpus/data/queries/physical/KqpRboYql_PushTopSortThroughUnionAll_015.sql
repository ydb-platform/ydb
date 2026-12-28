PRAGMA YqlSelect = "force"; select a + 1 as c from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2`) order by c limit 2;
