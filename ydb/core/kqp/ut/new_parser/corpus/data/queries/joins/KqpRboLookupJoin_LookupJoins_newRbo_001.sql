PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- LookupJoin, PK left / Index21 right (probe t2 by SubKey2 and need t2.Value1)           
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.Key = 1
                ORDER BY t1.Value1, t2.Value1;
