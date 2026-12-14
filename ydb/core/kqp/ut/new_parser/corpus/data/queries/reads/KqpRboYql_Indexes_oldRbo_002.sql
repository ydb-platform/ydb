PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- используется Index212, still re-order is expected
                SELECT Value2 
                FROM Table 
                WHERE SubKey2 = "0"
                ORDER BY Value2;
