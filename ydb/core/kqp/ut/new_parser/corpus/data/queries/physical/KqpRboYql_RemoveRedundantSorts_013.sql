PRAGMA YqlSelect = "force"; PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; select a, b from (select a, b, c from `/Root/olap` order by c limit 3) where c > 3;
