PRAGMA YqlSelect = 'force';
SELECT id, name FROM `/Root/foo` WHERE name = '3_name' order by id;
