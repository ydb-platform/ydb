SELECT id, JSON_VALUE(jsonval, "$.col1") AS a, JSON_VALUE(jsondoc, "$.col1") AS b FROM `/Root/tableWithNulls`
                WHERE resource_id || "x" != "x" ORDER BY id
