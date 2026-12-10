SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Date) AS Utf8) LIKE "1970%17" ORDER BY id
