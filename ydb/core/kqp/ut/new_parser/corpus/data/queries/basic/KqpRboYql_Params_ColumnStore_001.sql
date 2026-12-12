declare $param as String;
SELECT id as id2 FROM `/Root/foo` WHERE name != $param order by id;
