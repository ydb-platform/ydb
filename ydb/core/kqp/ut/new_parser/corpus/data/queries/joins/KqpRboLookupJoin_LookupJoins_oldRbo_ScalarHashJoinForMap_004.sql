PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- MapJoin, Index212 left / Index212 right, no stream lookup needed
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.SubKey2 = "1" AND t2.SubKey2 = "1"
                ORDER BY t1.Value2, t2.Value2;
