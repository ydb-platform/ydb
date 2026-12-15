SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") || JSON_VALUE(jsonval, "$.col1") ILIKE "VAL1val1" ORDER BY id
