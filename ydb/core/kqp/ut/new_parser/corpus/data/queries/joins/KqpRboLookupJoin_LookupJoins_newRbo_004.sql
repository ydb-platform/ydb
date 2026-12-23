PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- LookupJoin, Index12 left / PK right (t1 via Index12 filter, probe t2 PK)              
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0"
                ORDER BY t1.Value1, t2.Value1;
