PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT SUM(new_column1), AVG(new_column1), MIN(uid), MAX(`timestamp`), COUNT(resource_id), SOME(level)
                FROM `/Root/olapStore/olapTable`
                WHERE uid = "uid_1000007"
