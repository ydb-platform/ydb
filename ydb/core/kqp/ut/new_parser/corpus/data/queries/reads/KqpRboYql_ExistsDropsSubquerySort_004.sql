PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where exists (select s.a from `/Root/t` as s where s.c > 5 order by s.c);
