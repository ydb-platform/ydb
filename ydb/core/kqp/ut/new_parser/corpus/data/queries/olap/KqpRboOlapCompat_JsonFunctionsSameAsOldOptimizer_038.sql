SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") || JSON_VALUE(jsonval, "$.\"col-abc\"") LIKE "val1%abc" AND id > 3 ORDER BY id
