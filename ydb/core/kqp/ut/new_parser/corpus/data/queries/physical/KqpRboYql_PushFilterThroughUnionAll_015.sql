PRAGMA YqlSelect = "force"; select c from (select a + 1 as c from `/Root/olap1` union all select a + 1 as c from `/Root/olap2`) where c = 2;
