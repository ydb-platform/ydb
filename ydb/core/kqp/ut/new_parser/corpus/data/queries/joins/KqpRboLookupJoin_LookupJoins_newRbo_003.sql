PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- LookupJoin, PK left / Index21 right by the point prefix SubKey2 and Value1, stream lookup for Value2
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0" AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
