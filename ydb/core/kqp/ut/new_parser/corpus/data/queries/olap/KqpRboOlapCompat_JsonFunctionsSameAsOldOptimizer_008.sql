SELECT id FROM `/Root/tableWithNulls` WHERE IF(JSON_VALUE(jsonval, "$.col1") = "val1", 1, 0) = 1 ORDER BY id
