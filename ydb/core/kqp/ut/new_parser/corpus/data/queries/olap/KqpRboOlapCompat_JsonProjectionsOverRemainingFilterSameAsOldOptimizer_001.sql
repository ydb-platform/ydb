SELECT id, JSON_VALUE(jsonval, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE level = 1 AND resource_id || "x" != "x" ORDER BY id
