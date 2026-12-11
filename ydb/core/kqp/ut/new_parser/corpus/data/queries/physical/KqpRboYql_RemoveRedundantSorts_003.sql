PRAGMA YqlSelect = "force"; PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; select a, b from (select a, b, c from `/Root/olap` order by c) order by a, b limit 2;
