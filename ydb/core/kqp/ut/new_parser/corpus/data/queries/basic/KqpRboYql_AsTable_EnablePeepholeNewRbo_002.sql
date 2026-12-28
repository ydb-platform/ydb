DECLARE $param AS List<Struct<id:Int32,value:String>>;
SELECT p.id, p.value || "!" AS marked
FROM AS_TABLE($param) AS p
WHERE p.id >= 2
ORDER BY p.id;
