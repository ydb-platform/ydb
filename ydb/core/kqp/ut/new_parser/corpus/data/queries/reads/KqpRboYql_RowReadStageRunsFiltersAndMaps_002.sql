PRAGMA YqlSelect = 'force'; select t.a, t.b, d.d from `/Root/t` as t join `/Root/dim` as d on t.a = d.a where t.c > 3;
