DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; INSERT INTO `/Root/t` SELECT * FROM AS_TABLE($items);
