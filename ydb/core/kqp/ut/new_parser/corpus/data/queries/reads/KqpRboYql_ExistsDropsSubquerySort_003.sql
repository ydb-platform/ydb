PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where t.a = 1 or exists (select s.a from `/Root/t` as s order by s.c);
