SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.\"col-abc\"") ILIKE "%A%b%" ORDER BY id
