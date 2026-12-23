SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") IS NULL AND id < 8 ORDER BY id
