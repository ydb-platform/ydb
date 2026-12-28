SELECT id, JSON_VALUE(jsonval, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" OR level = 2 ORDER BY id
