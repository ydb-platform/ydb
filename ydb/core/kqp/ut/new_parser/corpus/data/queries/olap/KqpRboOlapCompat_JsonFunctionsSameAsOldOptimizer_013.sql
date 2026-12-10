SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.col1") IS NOT NULL ORDER BY id
