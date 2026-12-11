SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj" DEFAULT "none" ON ERROR) = "none" AND id <= 5 ORDER BY id
