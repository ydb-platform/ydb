PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value10"
                    AND (`at` = "value21" OR `au` = "value21")
                    AND `o` = "value11"
                    AND `g` REGEXP "/value22/.*"
                    AND `g` REGEXP ".*value23.*"
                LIMIT 10;

SELECT * FROM $filter_query;
