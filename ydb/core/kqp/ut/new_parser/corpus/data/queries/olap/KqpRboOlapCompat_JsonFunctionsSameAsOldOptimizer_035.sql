SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") IN ("val1", "val2") ORDER BY id
