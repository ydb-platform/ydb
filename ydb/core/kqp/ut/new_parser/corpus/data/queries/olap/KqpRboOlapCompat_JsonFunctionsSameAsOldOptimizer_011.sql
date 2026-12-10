SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) LIKE "%16%" ORDER BY id
