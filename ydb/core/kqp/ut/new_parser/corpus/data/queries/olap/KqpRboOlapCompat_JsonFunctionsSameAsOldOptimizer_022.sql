SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Int32) AS Utf8) ILIKE "%1%6%" ORDER BY id
