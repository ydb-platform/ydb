PRAGMA ydb.OptDisableAutoIndexSelection = "false";

                -- LookupJoin, PK left / PK right (probe t2 by Key)
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.Key >= 0
                ORDER BY t1.Value1, t2.Value1;
