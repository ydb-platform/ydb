PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `ag`, `ah`, `ai`,
                    `aj`, `ak`, `al`,
                    `am`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value14"
                    AND `q` = "value08"
                LIMIT 10;

SELECT * FROM $filter_query;
