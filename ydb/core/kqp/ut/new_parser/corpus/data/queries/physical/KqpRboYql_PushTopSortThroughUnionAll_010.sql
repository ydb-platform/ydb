PRAGMA YqlSelect = "force"; select a as x from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2`) order by x limit 2;
