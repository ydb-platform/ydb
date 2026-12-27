--!syntax_v1

            DECLARE $items AS List<Struct<'Key':Int32?,'Data':Uint32?>>;

            UPSERT INTO EightShard
            SELECT * FROM AS_TABLE($items);
