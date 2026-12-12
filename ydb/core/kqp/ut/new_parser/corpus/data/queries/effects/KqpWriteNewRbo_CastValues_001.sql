--!syntax_v1

            -- TODO: Restore SELECT * after fixing RBO column order (Key, Text, Data instead of Data, Key, Text).
            SELECT Data, Key, Text FROM EightShard WHERE Key = 101;
