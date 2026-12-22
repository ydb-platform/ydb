DECLARE $param AS List<Struct<id:Int32,value:String>>;
SELECT p.id FROM AS_TABLE($param) AS p WHERE p.id > 10;
