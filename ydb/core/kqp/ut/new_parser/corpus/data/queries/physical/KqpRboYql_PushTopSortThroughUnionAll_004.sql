PRAGMA YqlSelect = "force"; $t = (select a, b from `/Root/olap1`); select a from (select a, b from $t union all select a, b from $t) order by a limit 2;
