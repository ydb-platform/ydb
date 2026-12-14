PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;

                SELECT c, i, `au`
                FROM `/Root/t1`
                WHERE 1 = 1
                    AND a BETWEEN CurrentUtcDatetime() - Interval("P1D") AND CurrentUtcDatetime()
                    AND `au` IS DISTINCT FROM NULL
                    AND i IS DISTINCT FROM NULL
                LIMIT 100;
