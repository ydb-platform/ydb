PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where t.a = 1 or exists (select s.a from `/Root/t` as s where s.c > 5 order by s.c);
