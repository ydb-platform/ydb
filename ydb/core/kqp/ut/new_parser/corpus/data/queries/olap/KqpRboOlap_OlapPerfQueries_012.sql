PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`,
                    `s`, `t`,
                    `v`, `w`, `y`,
                    `aa`, `aq`, `ar`,
                    `as`, `au`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value05"
                    AND j = "value09"
                    AND b = "value10"
                    AND `o` = "value11"
                    AND `q` = "value07"
                LIMIT 10;

SELECT * FROM $filter_query;
