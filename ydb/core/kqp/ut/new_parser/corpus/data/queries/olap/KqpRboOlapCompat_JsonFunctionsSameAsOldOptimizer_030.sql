SELECT id FROM `/Root/tableWithNulls` WHERE COALESCE(JSON_VALUE(jsonval, "$.missing"), "dflt") = "dflt" ORDER BY id
