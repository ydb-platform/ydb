SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) ILIKE "%1%6%" ORDER BY id
