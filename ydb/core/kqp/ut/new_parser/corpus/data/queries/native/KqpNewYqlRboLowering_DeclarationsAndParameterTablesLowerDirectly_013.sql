DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; INSERT INTO t SELECT * FROM AS_TABLE($items);
