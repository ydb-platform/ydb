PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- должен использоваться Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE Key >= 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
