PRAGMA YqlSelect = "force"; PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; select count(*) from (select a, b from (select a, b, c from `/Root/olap` order by c) limit 2);
