PRAGMA YqlSelect = "force"; select x from (select a as x, b as y from `/Root/olap1` union all select b as x, a as y from `/Root/olap2`) order by y desc limit 2;
