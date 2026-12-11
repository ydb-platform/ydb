SELECT JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) FROM `/Root/tableWithNulls` WHERE id = 1
