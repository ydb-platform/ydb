PRAGMA YqlSelect = "force"; select x, y from (select a as x, a as y from `/Root/olap1` union all select a as x, b as y from `/Root/olap2`) order by x, y limit 1;
