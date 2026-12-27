PRAGMA YqlSelect = "force"; select a from (select a, b from `/Root/olap1` union all select a, b from `/Root/olap2`) order by a limit 18446744073709551615 offset 4;
