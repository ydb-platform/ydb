PRAGMA YqlSelect = 'force'; select a + b as s from `/Root/t` where c > 3 order by s limit 2;
