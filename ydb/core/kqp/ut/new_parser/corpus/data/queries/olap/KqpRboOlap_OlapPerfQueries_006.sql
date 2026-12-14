PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `at`, `o`, `p`, `q`,
                    `w`, `z`, `r`,
                    `u`, `ao`,
                    `an`, `ap`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value13"
                    AND b = "value06"
                    AND `o` = "value07"
                    AND `p` = "value07"
                    AND `q` = "value08"
                LIMIT 10;

SELECT * FROM $filter_query;
