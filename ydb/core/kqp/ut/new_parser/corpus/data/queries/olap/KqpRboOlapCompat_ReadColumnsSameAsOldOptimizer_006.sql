SELECT JSON_VALUE(payload, "$.a") AS a FROM `/Root/foo` WHERE level > 1 ORDER BY a
