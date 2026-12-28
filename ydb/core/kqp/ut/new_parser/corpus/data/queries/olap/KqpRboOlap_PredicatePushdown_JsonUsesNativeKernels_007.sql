SELECT id FROM `/Root/foo` WHERE JSON_VALUE(jd, "$.x") = "v" ORDER BY id;
