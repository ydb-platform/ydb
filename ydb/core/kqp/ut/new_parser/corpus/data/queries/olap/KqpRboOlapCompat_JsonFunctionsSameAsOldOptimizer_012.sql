SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.\"col-abc\"") ILIKE "%A%b%" ORDER BY id
