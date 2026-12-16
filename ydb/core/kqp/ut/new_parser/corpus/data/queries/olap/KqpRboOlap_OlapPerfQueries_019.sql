PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`,
                    `av`, `ax`,
                    `aw`, `bb`, `ba`,
                    `ay`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value01"
                    AND bb = "value02"
                    AND az = "value03"
                LIMIT 10;

SELECT * FROM $filter_query;
