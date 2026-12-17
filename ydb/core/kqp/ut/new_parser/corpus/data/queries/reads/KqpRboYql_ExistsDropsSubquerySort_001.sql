PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where not exists (select s.a from `/Root/t` as s order by s.c);
