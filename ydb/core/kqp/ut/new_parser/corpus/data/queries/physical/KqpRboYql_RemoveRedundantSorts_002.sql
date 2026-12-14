PRAGMA YqlSelect = "force"; PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; select sum(c) from (select c from (select c from `/Root/olap` order by c limit 3) limit 3);
