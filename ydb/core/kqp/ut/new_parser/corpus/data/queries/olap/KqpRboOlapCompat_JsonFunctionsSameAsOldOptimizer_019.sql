SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1" PASSING "unused"u AS v) = "val1" ORDER BY id
