PRAGMA YqlSelect = "force"; select * from (select a from `/Root/olap` limit 5 offset 1) limit 2;
