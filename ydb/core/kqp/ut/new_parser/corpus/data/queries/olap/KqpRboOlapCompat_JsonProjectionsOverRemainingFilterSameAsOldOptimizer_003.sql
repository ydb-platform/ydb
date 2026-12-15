SELECT id, JSON_VALUE(jsondoc, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" ORDER BY id
