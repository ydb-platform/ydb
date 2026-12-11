PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";

            PRAGMA ydb.DisableBlockExecution;

            SELECT timestamp, resource_id, uid, level
            FROM `/Root/olapStore/olapTable`
            WHERE level >= 1
            ORDER BY level, resource_id
            LIMIT 5
