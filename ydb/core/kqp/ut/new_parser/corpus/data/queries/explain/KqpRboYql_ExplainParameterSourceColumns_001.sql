DECLARE $param AS List<Struct<id:Int32,value:String>>;
SELECT id, value FROM AS_TABLE($param);
