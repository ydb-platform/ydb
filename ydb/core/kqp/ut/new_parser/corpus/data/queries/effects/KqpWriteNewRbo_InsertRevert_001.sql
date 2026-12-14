--!syntax_v1

            DECLARE $rows AS List<Struct<Key: Uint64, Value: String>>;
            DECLARE $id AS Uint32;

            INSERT OR REVERT INTO `/Root/KeyValue`
            SELECT * FROM AS_TABLE($rows);

            UPSERT INTO `/Root/TxCheck` (Id) VALUES ($id);
