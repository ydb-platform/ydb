PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- используется Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE SubKey1 > 0
                ORDER BY Key, SubKey1, SubKey2;
