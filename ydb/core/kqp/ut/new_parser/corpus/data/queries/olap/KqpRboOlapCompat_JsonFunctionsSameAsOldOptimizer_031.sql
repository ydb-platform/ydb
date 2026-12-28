SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") = "val1" OR JSON_VALUE(jsonval, "$.col1") = "val2" ORDER BY id
