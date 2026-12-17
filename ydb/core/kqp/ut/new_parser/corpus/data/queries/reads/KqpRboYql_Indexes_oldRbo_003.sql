PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- не выбирается никакой индекс, так как PK основной таблицы имеет самый длинный point prefix, sort is free
                SELECT * 
                FROM Table `/Root/Table`
                WHERE Key = 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
