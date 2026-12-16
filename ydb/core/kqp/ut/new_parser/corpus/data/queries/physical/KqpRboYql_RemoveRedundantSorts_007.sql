PRAGMA YqlSelect = "force"; PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; select a, count(*) as n from (select a, b, c from `/Root/olap` order by c) group by a order by a;
