SELECT id, JSON_VALUE(jsondoc, "$.obj.obj_col2_int") || "!" AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" ORDER BY id
