DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; SELECT r.id, r.value FROM AS_TABLE($items) AS r WHERE r.a > 0;
