PRAGMA YqlSelect = 'force';
SELECT id as id2 FROM `/Root/foo` WHERE name != '3_name' order by id;
