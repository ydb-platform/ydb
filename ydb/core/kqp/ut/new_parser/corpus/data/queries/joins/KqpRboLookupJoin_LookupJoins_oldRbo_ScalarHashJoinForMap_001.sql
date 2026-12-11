PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- MapJoin, Index12 left side stream lookup for Value1+Value2 / PK right
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0" AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
