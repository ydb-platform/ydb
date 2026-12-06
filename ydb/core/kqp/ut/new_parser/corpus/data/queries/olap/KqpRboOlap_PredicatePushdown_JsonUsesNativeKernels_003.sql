SELECT id FROM `/Root/foo` WHERE JSON_VALUE(j, "$.x") = "v" ORDER BY id;
