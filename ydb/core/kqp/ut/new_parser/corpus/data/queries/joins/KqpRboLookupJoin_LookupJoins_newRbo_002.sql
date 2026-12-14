PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- LookupJoin, Index212 left / Index212 right             
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.SubKey2 >= "0"
                ORDER BY t1.Value2, t2.Value2;
