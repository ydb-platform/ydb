PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- MapJoin, PK left / Index21 right side stream lookup for Value2
                SELECT t1.Value2, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.Key = 0 AND t2.SubKey2 = "0"
                ORDER BY t1.Value2, t2.Value1;
