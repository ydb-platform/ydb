PRAGMA YqlSelect = 'force'; select a, b, c * 10 as d from `/Root/t` where c > 3 order by a, b limit 2;
