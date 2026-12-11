SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int") AS Int32) + 1 > 16 AND id < 3 ORDER BY id
