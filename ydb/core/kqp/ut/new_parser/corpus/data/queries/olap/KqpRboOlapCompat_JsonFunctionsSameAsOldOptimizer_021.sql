SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.missing" DEFAULT "dflt" ON EMPTY) = "dflt" AND id <= 5 ORDER BY id
