PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where exists (select s.a from `/Root/t` as s order by s.c limit 1 offset 3);
