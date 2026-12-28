PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

            SELECT AVG(unsigned_value), AVG(signed_value), AVG(float_value), AVG(large_float), AVG(double_value),
                   AVG(optional_unsigned), AVG(optional_signed), AVG(optional_float),
                   SUM(unsigned_value), MIN(unsigned_value), COUNT(optional_unsigned)
            FROM `/Root/numeric_aggregates`
         GROUP BY group_key ORDER BY COUNT(optional_unsigned)
